use std::fmt::Write;

use agent_client_protocol::v1::schema::ContentBlock;

use crate::event::{Envelope, Event, Participant, text_of};

#[derive(Debug, Clone)]
struct Line {
    seq: u64,
    from: Participant,
    text: String,
    extra: Vec<ContentBlock>,
}

impl Line {
    fn is_from_agent(&self, name: &str) -> bool {
        matches!(&self.from, Participant::Agent(agent) if agent == name)
    }
}

#[derive(Debug, Default)]
pub struct Chat {
    lines: Vec<Line>,
    delivered: usize,
    started: bool,
    limit: usize,
}

impl Chat {
    #[must_use]
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            ..Self::default()
        }
    }

    pub fn record(&mut self, envelope: &Envelope) {
        if let Event::Message { from, content } = &envelope.event {
            self.lines.push(Line {
                seq: envelope.seq,
                from: from.clone(),
                text: text_of(content),
                extra: content
                    .iter()
                    .filter(|block| !matches!(block, ContentBlock::Text(_)))
                    .cloned()
                    .collect(),
            });
        }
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
        let (earlier, fresh) = self.lines.split_at(self.delivered);
        let fresh = fresh
            .iter()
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

            let earlier = &earlier[earlier.len().saturating_sub(self.limit)..];
            if !earlier.is_empty() {
                text.push_str("\n\nEarlier messages:\n");
                render(&mut text, earlier.iter());
            }

            text.push_str("\n\nNew messages:\n");
        }

        render(&mut text, fresh.iter().copied());
        let blocks = std::iter::once(ContentBlock::from(text))
            .chain(fresh.iter().flat_map(|line| line.extra.iter().cloned()))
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
        let _ = write!(out, "[{}] {}", line.from.name(), line.text);
    }
}
