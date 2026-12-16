use std::collections::HashSet;
use std::fmt;

use agent_client_protocol::schema::MaybeUndefined;
use agent_client_protocol::v1::schema::{
    ContentBlock, CreateElicitationRequest, CreateElicitationResponse, RequestPermissionOutcome,
    RequestPermissionRequest, SessionConfigId, SessionConfigOptionValue, SessionId, SessionUpdate,
    StopReason,
};
use serde::{Deserialize, Serialize};

pub type HumanId = String;
pub type AgentId = String;
pub type ReqId = String;

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", content = "id", rename_all = "snake_case")]
pub enum Participant {
    Human(HumanId),
    Agent(AgentId),
}

impl Participant {
    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            Self::Human(name) | Self::Agent(name) => name,
        }
    }

    #[must_use]
    pub const fn renamed(&self, name: String) -> Self {
        match self {
            Self::Human(_) => Self::Human(name),
            Self::Agent(_) => Self::Agent(name),
        }
    }
}

impl fmt::Display for Participant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Human(name) => write!(f, "human:{name}"),
            Self::Agent(name) => write!(f, "agent:{name}"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    Join {
        who: Participant,
    },
    Leave {
        who: Participant,
    },
    Message {
        from: Participant,
        content: Vec<ContentBlock>,
    },
    AgentUpdate {
        agent: AgentId,
        update: SessionUpdate,
    },
    History {
        agent: AgentId,
        user: HumanId,
        session: SessionId,
        updates: Vec<SessionUpdate>,
    },
    TurnEnd {
        agent: AgentId,
        stop: Option<StopReason>,
        upto: u64,
    },
    PermissionAsk {
        id: ReqId,
        agent: AgentId,
        to: Vec<HumanId>,
        req: RequestPermissionRequest,
    },
    PermissionAnswer {
        id: ReqId,
        by: HumanId,
        outcome: RequestPermissionOutcome,
    },
    QuestionAsk {
        id: ReqId,
        agent: AgentId,
        to: Vec<HumanId>,
        req: CreateElicitationRequest,
    },
    QuestionAnswer {
        id: ReqId,
        by: HumanId,
        response: CreateElicitationResponse,
    },
    Cancel {
        by: HumanId,
    },
    Configure {
        by: HumanId,
        agent: AgentId,
        option: SessionConfigId,
        value: SessionConfigOptionValue,
    },
}

impl Event {
    #[must_use]
    pub fn is_from(&self, who: &Participant) -> bool {
        match (self, who) {
            (
                Self::Join { who: actor }
                | Self::Leave { who: actor }
                | Self::Message { from: actor, .. },
                _,
            ) => actor == who,
            (
                Self::AgentUpdate { agent: name, .. }
                | Self::History { agent: name, .. }
                | Self::TurnEnd { agent: name, .. }
                | Self::PermissionAsk { agent: name, .. }
                | Self::QuestionAsk { agent: name, .. },
                Participant::Agent(id),
            )
            | (
                Self::PermissionAnswer { by: name, .. }
                | Self::QuestionAnswer { by: name, .. }
                | Self::Cancel { by: name }
                | Self::Configure { by: name, .. },
                Participant::Human(id),
            ) => name == id,
            _ => false,
        }
    }

    #[must_use]
    pub const fn is_stored(&self) -> bool {
        match self {
            Self::AgentUpdate { update, .. } => {
                matches!(
                    update,
                    SessionUpdate::SessionInfoUpdate(_)
                        | SessionUpdate::AvailableCommandsUpdate(_)
                        | SessionUpdate::ConfigOptionUpdate(_)
                        | SessionUpdate::ToolCall(_)
                        | SessionUpdate::ToolCallUpdate(_)
                )
            }
            _ => true,
        }
    }

    #[must_use]
    pub fn bounded(&self) -> Option<Self> {
        let Self::AgentUpdate {
            agent,
            update: update @ (SessionUpdate::ToolCall(_) | SessionUpdate::ToolCallUpdate(_)),
        } = self
        else {
            return None;
        };
        let mut update = update.clone();
        crate::trim::update(&mut update);

        Some(Self::AgentUpdate {
            agent: agent.clone(),
            update,
        })
    }

    #[must_use]
    pub fn title(&self) -> MaybeUndefined<String> {
        match self {
            Self::AgentUpdate {
                update: SessionUpdate::SessionInfoUpdate(info),
                ..
            } => info.title.clone(),
            _ => MaybeUndefined::Undefined,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Envelope {
    pub seq: u64,
    pub at: i64,
    pub event: Event,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Down {
    Hello { present: Vec<Participant>, seq: u64 },
    Joined { you: Participant },
    Envelope(Box<Envelope>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoomInfo {
    pub id: String,
    pub title: Option<String>,
}

pub fn agent_names(present: impl IntoIterator<Item = Participant>) -> HashSet<AgentId> {
    present
        .into_iter()
        .filter_map(|who| match who {
            Participant::Agent(name) => Some(name),
            Participant::Human(_) => None,
        })
        .collect()
}

#[must_use]
pub fn text_of(content: &[ContentBlock]) -> String {
    content
        .iter()
        .filter_map(|block| match block {
            ContentBlock::Text(text) => Some(text.text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[must_use]
pub fn mentions(text: &str) -> Vec<&str> {
    text.split(|c: char| c.is_whitespace() || matches!(c, ',' | '.' | ':' | ';' | '!' | '?'))
        .filter_map(|word| word.strip_prefix('@'))
        .filter(|name| !name.is_empty())
        .collect()
}
