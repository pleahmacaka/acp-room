use agent_client_protocol::UntypedMessage;
use agent_client_protocol::v1::schema::{Meta, SessionInfoUpdate, SessionUpdate};
use serde_json::json;

pub const TASK_KEY: &str = "acp-room/task";

const PREFIX: &str = "async_task_";

pub(super) fn capabilities() -> Meta {
    let mut meta = Meta::new();
    meta.insert(
        "jetbrains".to_owned(),
        json!({ "air": { "version": 1, "capabilities": ["asyncTasks"] } }),
    );

    meta
}

pub(super) fn update(message: &UntypedMessage) -> Option<SessionUpdate> {
    if message.method != "session/update" {
        return None;
    }
    let update = message.params.get("update")?;
    let kind = update.get("sessionUpdate")?.as_str()?;
    if !kind.starts_with(PREFIX) {
        return None;
    }

    let mut meta = Meta::new();
    meta.insert(TASK_KEY.to_owned(), update.clone());

    Some(SessionUpdate::SessionInfoUpdate(
        SessionInfoUpdate::new().meta(meta),
    ))
}
