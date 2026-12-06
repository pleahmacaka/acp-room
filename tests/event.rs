use acp_room::event::{Event, mentions, text_of};

use crate::common::{agent, human, say};

#[test]
fn mentions_strip_punctuation() {
    assert_eq!(
        mentions("@codex, ask @claude-code: and email a@b"),
        ["codex", "claude-code"]
    );
    assert_eq!(mentions("no one @ here"), Vec::<&str>::new());
}

#[test]
fn actor_matches_the_sender() {
    assert!(say(human("alice"), "hi").is_from(&human("alice")));
    assert!(!say(human("alice"), "hi").is_from(&agent("alice")));
    assert!(Event::Cancel { by: "bob".into() }.is_from(&human("bob")));
    assert!(!Event::Cancel { by: "bob".into() }.is_from(&agent("bob")));
}

#[test]
fn participant_display_marks_kind() {
    assert_eq!(human("alice").to_string(), "human:alice");
    assert_eq!(agent("codex").to_string(), "agent:codex");
}

#[test]
fn text_of_joins_text_blocks() {
    assert_eq!(text_of(&["one".into(), "two".into()]), "one\ntwo");
}
