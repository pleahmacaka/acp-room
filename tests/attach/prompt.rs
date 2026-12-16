use acp_room::attach::prompt::{Chat, unframe};
use acp_room::event::{Envelope, Event, text_of};

use crate::common::{agent, human, say};

fn envelope(seq: u64, event: Event) -> Envelope {
    Envelope { seq, at: 0, event }
}

#[test]
fn first_prompt_carries_history_then_only_new_messages() {
    let mut chat = Chat::new(1, None);
    chat.record(&envelope(1, say(human("alice"), "old")));
    chat.record(&envelope(2, say(human("alice"), "recent")));
    chat.mark_history();
    chat.record(&envelope(3, say(human("alice"), "@codex go")));

    let first = text_of(&chat.compose("codex"));
    assert!(first.starts_with("You are codex"));
    assert!(first.contains("Earlier messages:\n[alice] recent"));
    assert!(!first.contains("old"));
    assert!(first.ends_with("New messages:\n[alice] @codex go"));

    chat.record(&envelope(4, say(agent("codex"), "done")));
    chat.record(&envelope(5, say(human("alice"), "thanks")));
    let second = text_of(&chat.compose("codex"));
    assert_eq!(second, "New messages since your last turn:\n[alice] thanks");
    assert_eq!(chat.last_seq(), 5);
}

#[test]
fn unframe_recovers_what_people_typed() {
    let mut chat = Chat::new(5, None);
    chat.record(&envelope(
        1,
        say(human("bob"), "earlier\n\nNew messages:\nquoted"),
    ));
    chat.mark_history();
    chat.record(&envelope(2, say(human("alice"), "line one\nline two")));
    chat.record(&envelope(3, say(human("alice"), "@codex go")));
    let first = text_of(&chat.compose("codex"));
    assert_eq!(
        unframe(&first).as_deref(),
        Some("line one\nline two\n@codex go")
    );

    chat.record(&envelope(4, say(human("alice"), "hi")));
    chat.record(&envelope(5, say(human("bob"), "@codex again")));
    let second = text_of(&chat.compose("codex"));
    assert_eq!(
        unframe(&second).as_deref(),
        Some("[alice] hi\n[bob] @codex again")
    );

    chat.record(&envelope(6, say(human("alice"), "@codex see\n[1] note")));
    let third = text_of(&chat.compose("codex"));
    assert_eq!(
        unframe(&third).as_deref(),
        Some("[alice] @codex see\n[1] note")
    );

    assert_eq!(unframe("a prompt typed into the harness"), None);
}

#[test]
fn custom_intro_frames_and_unframes() {
    let mut chat = Chat::new(5, None).with_intro(Some("Be brief, {name}.".to_owned()));
    chat.record(&envelope(1, say(human("alice"), "earlier")));
    chat.mark_history();
    chat.record(&envelope(2, say(human("alice"), "@codex go")));

    let first = text_of(&chat.compose("codex"));
    assert!(first.starts_with("Be brief, codex.\n\nEarlier messages:\n"));
    assert_eq!(unframe(&first).as_deref(), Some("@codex go"));
    assert_eq!(unframe("notes\n\nNew messages:\nnot a speaker line"), None);
}
