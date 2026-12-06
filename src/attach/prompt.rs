use std::fmt::Write;

use agent_client_protocol::v1::schema::{ContentBlock, SessionId, SessionUpdate};

use crate::event::{Envelope, Event, Participant, text_of};

const TRANSCRIPT_BUDGET: usize = 8 * 1024;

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
            text.push_str("New messages since your last turn:\n");
        } else {
            let _ = write!(
                text,
                "You are {me}, an AI agent in acp-room, a shared chat room with people and other agents. \
Each message starts with its speaker's name in brackets. Reply to the newest messages addressed to you; \
your reply is posted to the room."
            );

            let earlier = earlier.iter().filter(shown).collect::<Vec<_>>();
            let earlier = &earlier[earlier.len().saturating_sub(self.limit)..];
            if !earlier.is_empty() {
                text.push_str("\n\nEarlier messages:\n");
                render(&mut text, earlier.iter().copied());
            }

            text.push_str("\n\nNew messages:\n");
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
