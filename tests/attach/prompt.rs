use acp_room::attach::prompt::Chat;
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
