use acp_room::event::{Down, Event, RoomInfo};
use acp_room::link;
use agent_client_protocol::v1::schema::{ContentChunk, SessionInfoUpdate, SessionUpdate};
use uuid::Uuid;

use crate::common::{agent, human, join, recv, say, server, until};

#[tokio::test]
async fn same_name_gets_a_number() {
    let server = server(None).await;
    let url = server.new_room();

    let first = join(&url, agent("codex")).await;
    let second = join(&url, agent("codex")).await;

    assert_eq!(first.name, "codex");
    assert_eq!(second.name, "codex-2");
}

#[tokio::test]
async fn messages_fan_out_in_order() {
    let server = server(None).await;
    let url = server.new_room();
    let alice = join(&url, human("alice")).await;
    let mut bob = join(&url, human("bob")).await;

    alice.tx.send(say(human("alice"), "one"));
    alice.tx.send(say(human("alice"), "two"));

    let first = until(&mut bob.rx, |event| matches!(event, Event::Message { .. })).await;
    let second = until(&mut bob.rx, |event| matches!(event, Event::Message { .. })).await;
    assert!(first.seq < second.seq);
}

#[tokio::test]
async fn events_from_someone_else_are_dropped() {
    let server = server(None).await;
    let url = server.new_room();
    let mallory = join(&url, human("mallory")).await;
    let mut bob = join(&url, human("bob")).await;

    mallory.tx.send(say(human("bob"), "forged"));
    mallory.tx.send(say(human("mallory"), "real"));

    let message = until(&mut bob.rx, |event| matches!(event, Event::Message { .. })).await;
    assert!(matches!(message.event, Event::Message { from, .. } if from == human("mallory")));
}

#[tokio::test]
async fn replay_skips_agent_updates() {
    let server = server(None).await;
    let url = server.new_room();
    let codex = join(&url, agent("codex")).await;

    codex.tx.send(Event::AgentUpdate {
        agent: "codex".into(),
        update: SessionUpdate::AgentMessageChunk(ContentChunk::new("partial".into())),
    });
    codex.tx.send(say(agent("codex"), "whole"));

    let (_keep, mut late) = link::open(&url, Some(0)).await.unwrap();
    let mut replayed = Vec::new();
    loop {
        match recv(&mut late).await {
            Down::Envelope(envelope) => replayed.push(envelope.event),
            Down::Hello { present, .. } => {
                assert_eq!(present, [agent("codex")]);
                break;
            }
            Down::Joined { .. } => {}
        }
    }

    assert!(
        replayed
            .iter()
            .any(|event| matches!(event, Event::Message { .. }))
    );
    assert!(
        !replayed
            .iter()
            .any(|event| matches!(event, Event::AgentUpdate { .. }))
    );
}

#[tokio::test]
async fn leave_is_published_when_a_socket_closes() {
    let server = server(None).await;
    let url = server.new_room();
    let alice = join(&url, human("alice")).await;
    let mut bob = join(&url, human("bob")).await;

    drop(alice);

    let left = until(&mut bob.rx, |event| matches!(event, Event::Leave { .. })).await;
    assert!(matches!(left.event, Event::Leave { who } if who == human("alice")));
}

#[tokio::test]
async fn log_survives_a_restart() {
    let data = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    {
        let server = server(Some(data.path().to_owned())).await;
        let alice = join(&server.url(&id), human("alice")).await;
        alice.tx.send(say(human("alice"), "remember me"));
        let mut echo = alice.rx;
        until(&mut echo, |event| matches!(event, Event::Message { .. })).await;
    }

    let server = server(Some(data.path().to_owned())).await;
    let (_keep, mut rx) = link::open(&server.url(&id), Some(0)).await.unwrap();
    let message = until(&mut rx, |event| matches!(event, Event::Message { .. })).await;

    assert!(message.seq > 0);
    assert!(data.path().join(format!("{id}.jsonl")).exists());
}

#[tokio::test]
async fn rooms_are_named_by_uuid_and_must_exist_to_resume() {
    let server = server(None).await;

    assert!(link::open(&server.url("lobby"), None).await.is_err());
    assert!(link::open(&server.new_room(), Some(0)).await.is_err());
    assert!(link::open(&server.new_room(), None).await.is_ok());
}

#[tokio::test]
async fn list_shows_the_title_an_agent_set() {
    let server = server(None).await;
    let id = Uuid::new_v4().to_string();
    let mut codex = join(&server.url(&id), agent("codex")).await;

    codex.tx.send(Event::AgentUpdate {
        agent: "codex".into(),
        update: SessionUpdate::SessionInfoUpdate(SessionInfoUpdate::new().title("fix login")),
    });
    until(&mut codex.rx, |event| {
        matches!(event, Event::AgentUpdate { .. })
    })
    .await;

    let rooms = link::rooms(&server.base).await.unwrap();
    assert_eq!(
        rooms,
        [RoomInfo {
            id,
            title: Some("fix login".into())
        }]
    );
}
