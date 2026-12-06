use acp_room::connect::{self, Options, TurnPolicy};
use acp_room::event::Event;
use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v1::ConnectionTo;
use agent_client_protocol::v1::schema::{
    ContentBlock, ContentChunk, InitializeRequest, ListSessionsRequest, LoadSessionRequest,
    NewSessionRequest, PermissionOption, PermissionOptionKind, PromptRequest,
    RequestPermissionOutcome, RequestPermissionRequest, RequestPermissionResponse,
    SelectedPermissionOutcome, SessionId, SessionNotification, SessionUpdate, StopReason,
    ToolCallUpdate, ToolCallUpdateFields,
};
use agent_client_protocol::{Agent, Channel, Client};
use tokio::sync::mpsc::{self, UnboundedReceiver};

use crate::common::{WAIT, agent, human, join, say, server, until};

fn start(url: &str, turn: TurnPolicy) -> Channel {
    let (ours, theirs) = Channel::duplex();
    let options = Options {
        url: url.to_owned(),
        name: "alice".into(),
        turn,
    };
    tokio::spawn(connect::run(options, theirs));

    ours
}

async fn initialize(cx: &ConnectionTo<Agent>) {
    cx.send_request(InitializeRequest::new(ProtocolVersion::V1))
        .block_task()
        .await
        .unwrap();
}

async fn load(cx: &ConnectionTo<Agent>, room: &str) -> SessionId {
    initialize(cx).await;
    let session = SessionId::new(room.rsplit('/').next().unwrap());
    cx.send_request(LoadSessionRequest::new(
        session.clone(),
        std::env::temp_dir(),
    ))
    .block_task()
    .await
    .unwrap();

    session
}

async fn next_text(updates: &mut UnboundedReceiver<SessionUpdate>) -> (bool, String) {
    loop {
        let update = tokio::time::timeout(WAIT, updates.recv())
            .await
            .expect("timed out waiting for an update")
            .expect("client closed");
        let (user, chunk) = match update {
            SessionUpdate::UserMessageChunk(chunk) => (true, chunk),
            SessionUpdate::AgentMessageChunk(chunk) => (false, chunk),
            _ => continue,
        };
        if let ContentBlock::Text(text) = chunk.content {
            return (user, text.text);
        }
    }
}

fn recorder() -> (
    mpsc::UnboundedSender<SessionUpdate>,
    UnboundedReceiver<SessionUpdate>,
) {
    mpsc::unbounded_channel()
}

#[tokio::test]
async fn prompt_waits_for_the_mentioned_agent() {
    let server = server(None).await;
    let url = server.new_room();
    let mut codex = join(&url, agent("codex")).await;
    let (seen, mut updates) = recorder();

    Client
        .v1()
        .on_receive_notification(
            async move |notification: SessionNotification, _cx| {
                let _ = seen.send(notification.update);
                Ok(())
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .connect_with(start(&server.base, TurnPolicy::Wait), async move |cx| {
            let session = load(&cx, &url).await;
            let reply = cx
                .send_request(PromptRequest::new(session, vec!["@codex hi".into()]))
                .block_task();
            let reply = tokio::spawn(reply);

            let asked = until(&mut codex.rx, |event| {
                matches!(event, Event::Message { .. })
            })
            .await;
            assert!(!reply.is_finished());

            codex.tx.send(Event::AgentUpdate {
                agent: "codex".into(),
                update: SessionUpdate::AgentMessageChunk(ContentChunk::new("hello".into())),
            });
            codex.tx.send(say(agent("codex"), "hello"));
            codex.tx.send(Event::TurnEnd {
                agent: "codex".into(),
                stop: Some(StopReason::EndTurn),
                upto: asked.seq,
            });

            let response = reply.await.unwrap().unwrap();
            assert_eq!(response.stop_reason, StopReason::EndTurn);
            assert_eq!(
                next_text(&mut updates).await,
                (false, "[codex] hello".into())
            );

            Ok(())
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn prompt_without_mentions_ends_at_once_and_others_see_it() {
    let server = server(None).await;
    let url = server.new_room();
    let mut bob = join(&url, human("bob")).await;
    let (seen, mut updates) = recorder();

    Client
        .v1()
        .on_receive_notification(
            async move |notification: SessionNotification, _cx| {
                let _ = seen.send(notification.update);
                Ok(())
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .connect_with(start(&server.base, TurnPolicy::Wait), async move |cx| {
            let session = load(&cx, &url).await;
            let response = cx
                .send_request(PromptRequest::new(session, vec!["just a note".into()]))
                .block_task()
                .await?;
            assert_eq!(response.stop_reason, StopReason::EndTurn);

            let note = until(&mut bob.rx, |event| matches!(event, Event::Message { .. })).await;
            assert!(matches!(note.event, Event::Message { from, .. } if from == human("alice")));

            bob.tx.send(say(human("bob"), "seen"));
            assert_eq!(next_text(&mut updates).await, (true, "[bob] seen".into()));

            Ok(())
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn load_replays_the_log_before_answering() {
    let server = server(None).await;
    let url = server.new_room();
    let bob = join(&url, human("bob")).await;
    bob.tx.send(say(human("bob"), "earlier"));
    let mut bob_rx = bob.rx;
    until(&mut bob_rx, |event| matches!(event, Event::Message { .. })).await;
    let (seen, mut updates) = recorder();

    Client
        .v1()
        .on_receive_notification(
            async move |notification: SessionNotification, _cx| {
                let _ = seen.send(notification.update);
                Ok(())
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .connect_with(start(&server.base, TurnPolicy::Wait), async move |cx| {
            load(&cx, &url).await;

            assert_eq!(
                next_text(&mut updates).await,
                (true, "[bob] earlier".into())
            );
            Ok(())
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn permission_goes_to_the_named_human() {
    let server = server(None).await;
    let url = server.new_room();
    let mut codex = join(&url, agent("codex")).await;

    Client
        .v1()
        .on_receive_request(
            async move |request: RequestPermissionRequest, responder, _cx| {
                let option = request.options[0].option_id.clone();
                responder.respond(RequestPermissionResponse::new(
                    RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new(option)),
                ))
            },
            agent_client_protocol::on_receive_request!(),
        )
        .connect_with(start(&server.base, TurnPolicy::Wait), async move |cx| {
            let session = load(&cx, &url).await;
            let ask = RequestPermissionRequest::new(
                session,
                ToolCallUpdate::new("t1", ToolCallUpdateFields::new().title("rm -rf build")),
                vec![PermissionOption::new(
                    "ok",
                    "Allow",
                    PermissionOptionKind::AllowOnce,
                )],
            );
            codex.tx.send(Event::PermissionAsk {
                id: "codex-0".into(),
                agent: "codex".into(),
                to: vec!["alice".into()],
                req: ask,
            });

            let answer = until(&mut codex.rx, |event| {
                matches!(event, Event::PermissionAnswer { .. })
            })
            .await;
            let Event::PermissionAnswer { id, by, outcome } = answer.event else {
                unreachable!();
            };
            assert_eq!((id.as_str(), by.as_str()), ("codex-0", "alice"));
            assert!(matches!(outcome, RequestPermissionOutcome::Selected(_)));

            Ok(())
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn new_session_opens_a_listed_room() {
    let server = server(None).await;

    Client
        .v1()
        .connect_with(start(&server.base, TurnPolicy::Wait), async move |cx| {
            initialize(&cx).await;
            let session = cx
                .send_request(NewSessionRequest::new(std::env::temp_dir()))
                .block_task()
                .await?
                .session_id;
            let listed = cx
                .send_request(ListSessionsRequest::new())
                .block_task()
                .await?
                .sessions;

            assert_eq!(listed.len(), 1);
            assert_eq!(listed[0].session_id, session);

            let missing = cx
                .send_request(LoadSessionRequest::new(
                    SessionId::new(uuid::Uuid::new_v4().to_string()),
                    std::env::temp_dir(),
                ))
                .block_task()
                .await;
            assert!(missing.is_err());

            Ok(())
        })
        .await
        .unwrap();
}
