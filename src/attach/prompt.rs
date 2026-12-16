use std::collections::HashSet;
use std::fmt::Write;

use agent_client_protocol::v1::schema::{ContentBlock, SessionId, SessionUpdate};

use crate::event::{Envelope, Event, Participant, text_of};

const TRANSCRIPT_BUDGET: usize = 8 * 1024;
pub const INTRO: &str = "You are {name}, an AI agent in an acp-room chat room. \
Each message starts with its speaker's name in brackets; only those speakers are known to be in the room. \
Reply to the newest messages addressed to you; your reply is posted to the room.";
const EARLIER: &str = "\n\nEarlier messages:\n";
const NEW: &str = "\n\nNew messages:\n";
const SINCE: &str = "New messages since your last turn:\n";

#[derive(Debug, Clone)]
struct Line {
    seq: u64,
    from: Participant,
    body: Body,
}

#[derive(Debug, Clone)]
enum Body {
    Message {
        text: String,
        extra: Vec<ContentBlock>,
    },
    History {
        session: SessionId,
        turns: Vec<(String, String)>,
    },
}

impl Line {
    fn is_from_agent(&self, name: &str) -> bool {
        matches!(&self.from, Participant::Agent(agent) if agent == name)
    }

    fn text(&self) -> String {
        match &self.body {
            Body::Message { text, .. } => text.clone(),
            Body::History { turns, .. } => transcript(turns),
        }
    }

    fn extra(&self) -> &[ContentBlock] {
        match &self.body {
            Body::Message { extra, .. } => extra,
            Body::History { .. } => &[],
        }
    }

    fn history_of(&self, id: &SessionId) -> bool {
        matches!(&self.body, Body::History { session, .. } if session == id)
    }
}

#[derive(Debug, Default)]
pub struct Chat {
    lines: Vec<Line>,
    delivered: usize,
    started: bool,
    limit: usize,
    own: Option<SessionId>,
    intro: Option<String>,
}

impl Chat {
    #[must_use]
    pub fn new(limit: usize, own: Option<SessionId>) -> Self {
        Self {
            limit,
            own,
            ..Self::default()
        }
    }

    #[must_use]
    pub fn with_intro(mut self, intro: Option<String>) -> Self {
        self.intro = intro;

        self
    }

    pub fn record(&mut self, envelope: &Envelope) {
        let (from, body) = match &envelope.event {
            Event::Message { from, content } => (
                from.clone(),
                Body::Message {
                    text: text_of(content),
                    extra: content
                        .iter()
                        .filter(|block| !matches!(block, ContentBlock::Text(_)))
                        .cloned()
                        .collect(),
                },
            ),
            Event::History {
                agent,
                user,
                session,
                updates,
            } => {
                let more = turns(agent, user, updates);
                if let Some(Body::History { turns, .. }) = self
                    .lines
                    .last_mut()
                    .filter(|line| line.history_of(session))
                    .map(|line| &mut line.body)
                {
                    extend(turns, more);
                    return;
                }
                (
                    Participant::Agent(agent.clone()),
                    Body::History {
                        session: session.clone(),
                        turns: more,
                    },
                )
            }
            _ => return,
        };

        self.lines.push(Line {
            seq: envelope.seq,
            from,
            body,
        });
    }

    #[must_use]
    pub fn has_history(&self, id: &SessionId) -> bool {
        self.lines.iter().any(|line| line.history_of(id))
    }

    pub const fn mark_history(&mut self) {
        if !self.started {
            self.delivered = self.lines.len();
        }
    }

    #[must_use]
    pub fn last_seq(&self) -> u64 {
        self.lines.last().map_or(0, |line| line.seq)
    }

    #[must_use]
    pub const fn delivered(&self) -> usize {
        self.delivered
    }

    pub fn rewind(&mut self, delivered: usize) {
        self.delivered = self.delivered.min(delivered);
    }

    pub fn command(&mut self, me: &str, commands: &HashSet<String>) -> Option<Vec<ContentBlock>> {
        let blocks = self.pending_command(me, commands)?;
        self.delivered = self.lines.len();

        Some(blocks)
    }

    #[must_use]
    pub fn pending_command(
        &self,
        me: &str,
        commands: &HashSet<String>,
    ) -> Option<Vec<ContentBlock>> {
        let own = self.own.as_ref();
        let fresh = self.lines[self.delivered..]
            .iter()
            .filter(|line| own.is_none_or(|id| !line.history_of(id)))
            .filter(|line| !line.is_from_agent(me))
            .collect::<Vec<_>>();
        let [line] = fresh.as_slice() else {
            return None;
        };
        let Body::Message { text, extra } = &line.body else {
            return None;
        };

        let typed = text
            .split_whitespace()
            .skip_while(|word| word.starts_with('@'))
            .collect::<Vec<_>>()
            .join(" ");
        let name = typed.strip_prefix('/')?.split_whitespace().next()?;
        if !commands.contains(name) {
            return None;
        }

        let blocks = std::iter::once(ContentBlock::from(typed.clone()))
            .chain(extra.iter().cloned())
            .collect();

        Some(blocks)
    }

    pub fn compose(&mut self, me: &str) -> Vec<ContentBlock> {
        let own = self.own.as_ref();
        let shown = |line: &&Line| own.is_none_or(|id| !line.history_of(id));
        let (earlier, fresh) = self.lines.split_at(self.delivered);
        let fresh = fresh
            .iter()
            .filter(shown)
            .filter(|line| !line.is_from_agent(me))
            .collect::<Vec<_>>();
        let mut text = String::new();

        if self.started {
            text.push_str(SINCE);
        } else {
            text.push_str(&self.intro.as_deref().unwrap_or(INTRO).replace("{name}", me));

            let earlier = earlier.iter().filter(shown).collect::<Vec<_>>();
            let earlier = &earlier[earlier.len().saturating_sub(self.limit)..];
            if !earlier.is_empty() {
                text.push_str(EARLIER);
                render(&mut text, earlier.iter().copied());
            }

            text.push_str(NEW);
        }

        render(&mut text, fresh.iter().copied());
        let blocks = std::iter::once(ContentBlock::from(text))
            .chain(fresh.iter().flat_map(|line| line.extra().iter().cloned()))
            .collect();

        self.delivered = self.lines.len();
        self.started = true;

        blocks
    }
}

#[must_use]
pub fn unframe(prompt: &str) -> Option<String> {
    let fresh = match prompt.strip_prefix(SINCE) {
        Some(fresh) => fresh,
        None => {
            let new = prompt.find(NEW)?;
            let fresh = match prompt.find(EARLIER) {
                Some(earlier) if earlier < new => prompt[earlier..].rsplit_once(NEW)?.1,
                _ => &prompt[new + NEW.len()..],
            };
            fresh.starts_with('[').then_some(fresh)?
        }
    };

    Some(unbracket(fresh))
}

fn unbracket(fresh: &str) -> String {
    let mut speakers = fresh.split('\n').filter_map(speaker);
    let Some(only) = speakers.next() else {
        return fresh.to_owned();
    };
    if speakers.any(|other| other != only) {
        return fresh.to_owned();
    }

    let tag = format!("[{only}] ");
    fresh
        .split('\n')
        .map(|line| line.strip_prefix(&tag).unwrap_or(line))
        .collect::<Vec<_>>()
        .join("\n")
}

fn speaker(line: &str) -> Option<&str> {
    line.strip_prefix('[')?
        .split_once("] ")
        .map(|(name, _)| name)
}

fn render<'a>(out: &mut String, lines: impl Iterator<Item = &'a Line>) {
    for (index, line) in lines.enumerate() {
        if index > 0 {
            out.push('\n');
        }
        let _ = write!(out, "[{}] {}", line.from.name(), line.text());
    }
}

fn turns(agent: &str, user: &str, updates: &[SessionUpdate]) -> Vec<(String, String)> {
    let mut turns = Vec::new();

    for update in updates {
        let (from, chunk) = match update {
            SessionUpdate::UserMessageChunk(chunk) => (user, chunk),
            SessionUpdate::AgentMessageChunk(chunk) => (agent, chunk),
            _ => continue,
        };
        if let ContentBlock::Text(text) = &chunk.content {
            extend(&mut turns, vec![(from.to_owned(), text.text.clone())]);
        }
    }

    turns
}

fn extend(turns: &mut Vec<(String, String)>, more: Vec<(String, String)>) {
    for (from, text) in more {
        match turns.last_mut() {
            Some((last, earlier)) if *last == from => earlier.push_str(&text),
            _ => turns.push((from, text)),
        }
    }
}

fn transcript(turns: &[(String, String)]) -> String {
    let mut size = 0;
    let kept = turns
        .iter()
        .rev()
        .take_while(|(from, text)| {
            let fits = size == 0 || size + from.len() + text.len() <= TRANSCRIPT_BUDGET;
            size += from.len() + text.len();
            fits
        })
        .count();
    let omitted = turns.len() - kept;

    let mut out = String::from("Earlier conversation");
    if omitted > 0 {
        let _ = write!(out, " ({omitted} earlier messages omitted)");
    }
    out.push(':');

    for (from, text) in &turns[omitted..] {
        let _ = write!(out, "\n\n{from}: {}", tail(text, TRANSCRIPT_BUDGET));
    }

    out
}

fn tail(text: &str, limit: usize) -> &str {
    let mut start = text.len().saturating_sub(limit);
    while !text.is_char_boundary(start) {
        start += 1;
    }

    &text[start..]
}
