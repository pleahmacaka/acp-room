use acp_room::attach::{self, Options};
use acp_room::event::{Event, text_of};
use agent_client_protocol::v1::schema::{
    ContentChunk, InitializeRequest, InitializeResponse, NewSessionRequest, NewSessionResponse,
    PromptRequest, PromptResponse, SessionId, SessionNotification, SessionUpdate, StopReason,
};
use agent_client_protocol::{Agent, Channel, DynConnectTo};

use crate::common::{agent, human, join, say, server, until};

fn echo_harness() -> DynConnectTo<agent_client_protocol::Client> {
    let (ours, theirs) = Channel::duplex();

    tokio::spawn(
        Agent
            .v1()
            .on_receive_request(
                async |request: InitializeRequest, responder, _cx| {
                    responder.respond(InitializeResponse::new(request.protocol_version))
                },
                agent_client_protocol::on_receive_request!(),
            )
            .on_receive_request(
                async |_: NewSessionRequest, responder, _cx| {
                    responder.respond(NewSessionResponse::new(SessionId::new("echo")))
                },
                agent_client_protocol::on_receive_request!(),
            )
            .on_receive_request(
                async |request: PromptRequest, responder, cx| {
                    let reply = format!("echo: {}", text_of(&request.prompt));
                    cx.send_notification(SessionNotification::new(
                        request.session_id,
                        SessionUpdate::AgentMessageChunk(ContentChunk::new(reply.into())),
                    ))?;
                    responder.respond(PromptResponse::new(StopReason::EndTurn))
                },
                agent_client_protocol::on_receive_request!(),
            )
            .connect_to(theirs),
    );

    DynConnectTo::new(ours)
}

fn options(url: &str, cwd: &std::path::Path) -> Options {
    Options {
        url: url.to_owned(),
        owner: Some("alice".into()),
        cwd: cwd.to_owned(),
        history: 10,
        session: None,
    }
}

fn spoken_by(event: &Event, name: &str) -> Option<String> {
    match event {
        Event::Message { from, content, .. } if *from == agent(name) => Some(text_of(content)),
        _ => None,
    }
}

#[tokio::test]
async fn mention_wakes_the_agent_and_its_reply_reaches_the_room() {
    let server = server(None).await;
    let url = server.new_room();
    let cwd = tempfile::tempdir().unwrap();
    let mut alice = join(&url, human("alice")).await;
    tokio::spawn(attach::run(
        options(&url, cwd.path()),
        "echo".into(),
        echo_harness(),
    ));
    until(
        &mut alice.rx,
        |event| matches!(event, Event::Join { who } if *who == agent("echo")),
    )
    .await;

    alice.tx.send(say(human("alice"), "no mention here"));
    alice.tx.send(say(human("alice"), "@echo hello"));
    let asked = until(&mut alice.rx, |event| {
        matches!(event, Event::Message { content, .. } if text_of(content) == "@echo hello")
    })
    .await;

    let reply = until(&mut alice.rx, |event| spoken_by(event, "echo").is_some()).await;
    let text = spoken_by(&reply.event, "echo").unwrap();
    assert!(text.starts_with("echo: You are echo"));
    assert!(text.contains("[alice] no mention here\n[alice] @echo hello"));

    let end = until(&mut alice.rx, |event| {
        matches!(event, Event::TurnEnd { .. })
    })
    .await;
    assert!(matches!(end.event, Event::TurnEnd { upto, .. } if upto == asked.seq));
}
