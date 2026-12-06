use acp_room::attach::local::Local;
use agent_client_protocol::v1::schema::{
    CreateTerminalRequest, ReadTextFileRequest, SessionId, WriteTextFileRequest,
};

fn session() -> SessionId {
    SessionId::new("test")
}

#[test]
fn paths_outside_the_root_are_refused() {
    let root = tempfile::tempdir().unwrap();
    let local = Local::new(root.path()).unwrap();

    assert!(local.confine(&root.path().join("new/file.txt")).is_ok());
    assert!(local.confine(&root.path().join("../escape.txt")).is_err());
    assert!(local.confine(&std::env::temp_dir()).is_err());
}

#[tokio::test]
async fn write_then_read_a_line_range() {
    let root = tempfile::tempdir().unwrap();
    let local = Local::new(root.path()).unwrap();
    let path = root.path().join("notes/a.txt");

    local
        .write(&WriteTextFileRequest::new(
            session(),
            &path,
            "one\ntwo\nthree\n",
        ))
        .await
        .unwrap();
    let text = local
        .read(&ReadTextFileRequest::new(session(), &path).line(2).limit(1))
        .await
        .unwrap();

    assert_eq!(text, "two\n");
}

#[tokio::test]
async fn terminal_reports_output_and_exit_code() {
    let root = tempfile::tempdir().unwrap();
    let local = Local::new(root.path()).unwrap();

    let id = local
        .create_terminal(&CreateTerminalRequest::new(
            session(),
            "echo hello && exit 3",
        ))
        .unwrap();
    let status = local.wait(&id).await.unwrap();
    let output = local.output(&id).unwrap();

    assert_eq!(status.exit_code, Some(3));
    assert!(output.output.contains("hello"));
    assert!(!output.truncated);

    local.release(&id).unwrap();
    assert!(local.output(&id).is_err());
}

#[tokio::test]
async fn terminal_output_keeps_the_tail() {
    let root = tempfile::tempdir().unwrap();
    let local = Local::new(root.path()).unwrap();

    let id = local
        .create_terminal(
            &CreateTerminalRequest::new(session(), "echo 0123456789").output_byte_limit(4),
        )
        .unwrap();
    local.wait(&id).await.unwrap();
    let output = local.output(&id).unwrap();

    assert!(output.truncated);
    assert!(output.output.len() <= 4);
}
