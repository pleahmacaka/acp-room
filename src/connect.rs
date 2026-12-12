use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};

use agent_client_protocol::v1::schema::{
    AgentCapabilities, CancelNotification, ContentBlock, ContentChunk, CreateElicitationRequest,
    CreateElicitationResponse, ElicitationAction, ElicitationMode, ElicitationScope,
    Implementation, InitializeRequest, InitializeResponse, ListSessionsRequest,
    ListSessionsResponse, LoadSessionRequest, LoadSessionResponse, Meta, NewSessionRequest,
    NewSessionResponse, PromptRequest, PromptResponse, RequestPermissionOutcome,
    RequestPermissionRequest, SessionCapabilities, SessionId, SessionInfo, SessionListCapabilities,
    SessionNotification, SessionUpdate, StopReason, ToolCallId,
};
use agent_client_protocol::v1::{ConnectionTo, Responder};
use agent_client_protocol::{Agent, Client, ConnectTo, Error, RequestCancellationHandle};
use anyhow::Context;
use serde_json::json;
use tokio::sync::mpsc::UnboundedReceiver;
use uuid::Uuid;

use crate::event::{
    AgentId, Down, Envelope, Event, HumanId, Participant, ReqId, agent_names, mentions, text_of,
};
use crate::link::{self, RoomSender};
use crate::lock;

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum TurnPolicy {
    Wait,
    Immediate,
}

#[derive(Debug, Clone)]
pub struct Options {
    pub url: String,
    pub name: HumanId,
    pub turn: TurnPolicy,
}

pub async fn run(options: Options, client: impl ConnectTo<Agent> + 'static) -> anyhow::Result<()> {
    let sessions = Sessions::new(options);
    let (on_new, on_load, on_list, on_prompt, on_cancel) = (
        sessions.clone(),
        sessions.clone(),
        sessions.clone(),
        sessions.clone(),
        sessions,
    );

    Agent
        .v1()
        .name("acp-room")
        .on_receive_request(
            async |request: InitializeRequest, responder, _cx| {
                let capabilities = AgentCapabilities::new()
                    .load_session(true)
                    .session_capabilities(
                        SessionCapabilities::new().list(SessionListCapabilities::new()),
                    );
                responder.respond(
                    InitializeResponse::new(request.protocol_version)
                        .agent_capabilities(capabilities)
                        .agent_info(Implementation::new("acp-room", env!("CARGO_PKG_VERSION"))),
                )
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |_: NewSessionRequest, responder: Responder<NewSessionResponse>, cx| {
                let id = SessionId::new(Uuid::new_v4().to_string());
                let opened = on_new.open(&cx, id.clone(), false).await;
                responder.respond_with_result(
                    opened
                        .map(|()| NewSessionResponse::new(id))
                        .map_err(|error| internal(&error)),
                )
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |request: LoadSessionRequest,
                        responder: Responder<LoadSessionResponse>,
                        cx| {
                let opened = on_load.open(&cx, request.session_id, true).await;
                responder.respond_with_result(
                    opened
                        .map(|()| LoadSessionResponse::new())
                        .map_err(|error| Error::invalid_params().data(format!("{error:#}"))),
                )
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |request: ListSessionsRequest,
                        responder: Responder<ListSessionsResponse>,
                        _cx| {
                let listed = on_list.list(request.cwd).await;
                responder.respond_with_result(listed.map_err(|error| internal(&error)))
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |request: PromptRequest, responder: Responder<PromptResponse>, _cx| {
                match on_prompt.get(&request.session_id) {
                    Some(session) => session.prompt(request.prompt, responder),
                    None => responder
                        .respond_with_error(Error::invalid_params().data("unknown session")),
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_notification(
            async move |notification: CancelNotification, _cx| {
                if let Some(session) = on_cancel.get(&notification.session_id) {
                    session.cancel();
                }
                Ok(())
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .connect_to(client)
        .await?;

    Ok(())
}

#[derive(Clone)]
struct Sessions {
    options: Arc<Options>,
    open: Arc<Mutex<HashMap<SessionId, Session>>>,
}

impl Sessions {
    fn new(options: Options) -> Self {
        Self {
            options: Arc::new(options),
            open: Arc::default(),
        }
    }

    fn get(&self, id: &SessionId) -> Option<Session> {
        lock(&self.open).get(id).cloned()
    }

    async fn list(&self, cwd: Option<PathBuf>) -> anyhow::Result<ListSessionsResponse> {
        let cwd = match cwd {
            Some(cwd) => cwd,
            None => std::env::current_dir()?,
        };
        let sessions = link::rooms(&self.options.url)
            .await?
            .into_iter()
            .map(|room| SessionInfo::new(room.id, cwd.clone()).title(room.title))
            .collect();

        Ok(ListSessionsResponse::new(sessions))
    }

    async fn open(
        &self,
        cx: &ConnectionTo<Client>,
        id: SessionId,
        replay: bool,
    ) -> anyhow::Result<()> {
        if self.get(&id).is_some() {
            return Ok(());
        }

        let url = link::room_url(&self.options.url, &id.0);
        let (room, mut rx) = link::open(&url, replay.then_some(0)).await?;
        room.send(Event::Join {
            who: Participant::Human(self.options.name.clone()),
        });

        let session = Session {
            turn: self.options.turn,
            id: id.clone(),
            room,
            state: Arc::default(),
        };

        loop {
            match rx.recv().await.context("room closed before joining")? {
                Down::Envelope(envelope) => {
                    if replay {
                        session.replay(cx, &envelope);
                    }
                }
                Down::Hello { present, .. } => session.lock().agents = agent_names(present),
                Down::Joined { you } => {
                    you.name().clone_into(&mut session.lock().me);
                    break;
                }
            }
        }

        lock(&self.open).insert(id, session.clone());
        let pump = cx.clone();
        cx.spawn(async move {
            session.pump(&pump, rx).await;
            Ok(())
        })?;

        Ok(())
    }
}

#[derive(Clone)]
struct Session {
    turn: TurnPolicy,
    id: SessionId,
    room: RoomSender,
    state: Arc<Mutex<State>>,
}

#[derive(Default)]
struct State {
    me: HumanId,
    agents: HashSet<AgentId>,
    turns: HashMap<u64, Turn>,
    next_turn: u64,
    echoes: VecDeque<Option<u64>>,
    streaming: HashSet<AgentId>,
    speaker: Option<AgentId>,
    asks: HashMap<ReqId, RequestCancellationHandle>,
}

struct Turn {
    seq: Option<u64>,
    agents: HashSet<AgentId>,
    responder: Responder<PromptResponse>,
}

impl State {
    fn finish_turns(&mut self) {
        let done = self
            .turns
            .iter()
            .filter(|(_, turn)| turn.seq.is_some() && turn.agents.is_empty())
            .map(|(id, _)| *id)
            .collect::<Vec<_>>();

        for turn in done.iter().filter_map(|id| self.turns.remove(id)) {
            let _ = turn
                .responder
                .respond(PromptResponse::new(StopReason::EndTurn));
        }
    }

    fn agent_left(&mut self, agent: &str) {
        self.agents.remove(agent);
        for turn in self.turns.values_mut() {
            turn.agents.remove(agent);
        }
        self.finish_turns();
    }

    fn turn_ended(&mut self, agent: &str, upto: u64) {
        self.streaming.remove(agent);
        if self.speaker.as_deref() == Some(agent) {
            self.speaker = None;
        }
        for turn in self.turns.values_mut() {
            if turn.seq.is_some_and(|seq| seq <= upto) {
                turn.agents.remove(agent);
            }
        }
        self.finish_turns();
    }
}

impl Session {
    fn lock(&self) -> MutexGuard<'_, State> {
        lock(&self.state)
    }

    fn prompt(
        &self,
        prompt: Vec<ContentBlock>,
        responder: Responder<PromptResponse>,
    ) -> agent_client_protocol::Result<()> {
        let mut state = self.lock();
        let text = text_of(&prompt);
        let wanted = mentions(&text)
            .into_iter()
            .filter(|name| state.agents.contains(*name))
            .map(str::to_owned)
            .collect::<HashSet<_>>();

        self.room.send(Event::Message {
            from: Participant::Human(state.me.clone()),
            content: prompt,
        });

        if wanted.is_empty() || self.turn == TurnPolicy::Immediate {
            state.echoes.push_back(None);
            drop(state);
            return responder.respond(PromptResponse::new(StopReason::EndTurn));
        }

        let id = state.next_turn;
        state.next_turn += 1;
        state.echoes.push_back(Some(id));
        state.turns.insert(
            id,
            Turn {
                seq: None,
                agents: wanted,
                responder,
            },
        );

        Ok(())
    }

    fn cancel(&self) {
        let (me, turns) = {
            let mut state = self.lock();
            (state.me.clone(), state.turns.drain().collect::<Vec<_>>())
        };

        self.room.send(Event::Cancel { by: me });
        for (_, turn) in turns {
            let _ = turn
                .responder
                .respond(PromptResponse::new(StopReason::Cancelled));
        }
    }

    async fn pump(&self, cx: &ConnectionTo<Client>, mut rx: UnboundedReceiver<Down>) {
        while let Some(down) = rx.recv().await {
            match down {
                Down::Hello { present, .. } => self.lock().agents = agent_names(present),
                Down::Joined { you } => you.name().clone_into(&mut self.lock().me),
                Down::Envelope(envelope) => self.live(cx, *envelope),
            }
        }
    }

    fn replay(&self, cx: &ConnectionTo<Client>, envelope: &Envelope) {
        match &envelope.event {
            Event::Message { from, content } => {
                self.notify_all(cx, chunks(from, envelope.seq, content.clone()));
            }
            Event::AgentUpdate {
                update: update @ SessionUpdate::SessionInfoUpdate(_),
                ..
            } => self.notify(cx, update.clone()),
            Event::History {
                agent,
                user,
                updates,
                ..
            } => self.notify_all(cx, history(agent, user, updates.clone())),
            _ => {}
        }
    }

    fn live(&self, cx: &ConnectionTo<Client>, envelope: Envelope) {
        match envelope.event {
            Event::Join {
                who: Participant::Agent(name),
            } => {
                self.lock().agents.insert(name);
            }
            Event::Leave {
                who: Participant::Agent(name),
            } => self.lock().agent_left(&name),
            Event::Message { from, content } => self.message(cx, envelope.seq, &from, content),
            Event::AgentUpdate { agent, update } => self.agent_update(cx, &agent, update),
            Event::History {
                agent,
                user,
                updates,
                ..
            } => self.notify_all(cx, history(&agent, &user, updates)),
            Event::TurnEnd { agent, upto, .. } => self.lock().turn_ended(&agent, upto),
            Event::PermissionAsk { id, agent, to, req } => self.ask(cx, id, &agent, &to, req),
            Event::QuestionAsk { id, agent, to, req } => self.question(cx, id, &agent, &to, req),
            Event::PermissionAnswer { id, by, .. } | Event::QuestionAnswer { id, by, .. } => {
                let handle = {
                    let mut state = self.lock();
                    if by == state.me {
                        None
                    } else {
                        state.asks.remove(&id)
                    }
                };
                if let Some(handle) = handle {
                    let _ = handle.cancel();
                }
            }
            Event::Join { .. }
            | Event::Leave { .. }
            | Event::Cancel { .. }
            | Event::Configure { .. } => {}
        }
    }

    fn message(
        &self,
        cx: &ConnectionTo<Client>,
        seq: u64,
        from: &Participant,
        content: Vec<ContentBlock>,
    ) {
        let show = {
            let mut state = self.lock();
            match from {
                Participant::Human(name) if *name == state.me => {
                    if let Some(Some(id)) = state.echoes.pop_front()
                        && let Some(turn) = state.turns.get_mut(&id)
                    {
                        turn.seq = Some(seq);
                    }
                    false
                }
                Participant::Agent(name) => !state.streaming.contains(name),
                Participant::Human(_) => true,
            }
        };

        if show {
            self.notify_all(cx, chunks(from, seq, content));
        }
    }

    fn agent_update(&self, cx: &ConnectionTo<Client>, agent: &str, update: SessionUpdate) {
        let update = match update {
            SessionUpdate::AgentMessageChunk(mut chunk) => {
                let mut state = self.lock();
                if state.speaker.as_deref() != Some(agent) {
                    chunk.content = labeled(agent, chunk.content, state.speaker.is_some());
                    state.speaker = Some(agent.to_owned());
                }
                state.streaming.insert(agent.to_owned());
                SessionUpdate::AgentMessageChunk(chunk)
            }
            update
            @ (SessionUpdate::AgentThoughtChunk(_) | SessionUpdate::SessionInfoUpdate(_)) => update,
            update @ (SessionUpdate::ToolCall(_) | SessionUpdate::ToolCallUpdate(_)) => {
                scoped_tool(agent, update)
            }
            _ => return,
        };

        self.notify(cx, update);
    }

    fn ask(
        &self,
        cx: &ConnectionTo<Client>,
        id: ReqId,
        agent: &str,
        to: &[HumanId],
        mut req: RequestPermissionRequest,
    ) {
        let me = self.lock().me.clone();

        if !to.contains(&me) {
            let title = req.tool_call.fields.title.unwrap_or_default();
            let notice = format!("\n[{agent}] asks for permission: {title}\n");
            self.notify(
                cx,
                SessionUpdate::AgentMessageChunk(ContentChunk::new(notice.into())),
            );
            return;
        }

        req.session_id = self.id.clone();
        req.tool_call.tool_call_id = scoped(agent, &req.tool_call.tool_call_id);
        let sent = cx.send_request(req);
        self.lock()
            .asks
            .insert(id.clone(), sent.cancellation_handle());

        let session = self.clone();
        let _ = cx.spawn(async move {
            let outcome = match sent.block_task().await {
                Ok(response) => response.outcome,
                Err(_) => RequestPermissionOutcome::Cancelled,
            };
            let pending = session.lock().asks.remove(&id).is_some();
            if pending {
                session.room.send(Event::PermissionAnswer {
                    id,
                    by: me,
                    outcome,
                });
            }
            Ok(())
        });
    }

    fn question(
        &self,
        cx: &ConnectionTo<Client>,
        id: ReqId,
        agent: &str,
        to: &[HumanId],
        mut req: CreateElicitationRequest,
    ) {
        let me = self.lock().me.clone();

        if !to.contains(&me) {
            let notice = format!("\n[{agent}] asks: {}\n", req.message);
            self.notify(
                cx,
                SessionUpdate::AgentMessageChunk(ContentChunk::new(notice.into())),
            );
            return;
        }

        if let ElicitationMode::Form(form) = &mut req.mode
            && let ElicitationScope::Session(scope) = &mut form.scope
        {
            scope.session_id = self.id.clone();
            scope.tool_call_id = scope.tool_call_id.as_ref().map(|call| scoped(agent, call));
        }
        let sent = cx.send_request(req);
        self.lock()
            .asks
            .insert(id.clone(), sent.cancellation_handle());

        let session = self.clone();
        let _ = cx.spawn(async move {
            let response = sent
                .block_task()
                .await
                .unwrap_or_else(|_| CreateElicitationResponse::new(ElicitationAction::Cancel));
            let pending = session.lock().asks.remove(&id).is_some();
            if pending {
                session.room.send(Event::QuestionAnswer {
                    id,
                    by: me,
                    response,
                });
            }
            Ok(())
        });
    }

    fn notify_all(
        &self,
        cx: &ConnectionTo<Client>,
        updates: impl IntoIterator<Item = SessionUpdate>,
    ) {
        for update in updates {
            self.notify(cx, update);
        }
    }

    fn notify(&self, cx: &ConnectionTo<Client>, update: SessionUpdate) {
        let _ = cx.send_notification(SessionNotification::new(self.id.clone(), update));
    }
}

fn internal(error: &anyhow::Error) -> Error {
    Error::internal_error().data(format!("{error:#}"))
}

fn chunks(
    from: &Participant,
    seq: u64,
    content: Vec<ContentBlock>,
) -> impl Iterator<Item = SessionUpdate> {
    let meta = Meta::from_iter([(
        "room".to_owned(),
        json!({ "from": from.to_string(), "seq": seq }),
    )]);
    let human = matches!(from, Participant::Human(_));

    labeled_blocks(from.name(), content).map(move |block| {
        let chunk = ContentChunk::new(block).meta(meta.clone());
        if human {
            SessionUpdate::UserMessageChunk(chunk)
        } else {
            SessionUpdate::AgentMessageChunk(chunk)
        }
    })
}

fn labeled_blocks(name: &str, content: Vec<ContentBlock>) -> impl Iterator<Item = ContentBlock> {
    let text = ContentBlock::from(format!("[{name}] {}", text_of(&content)));
    let rest = content
        .into_iter()
        .filter(|block| !matches!(block, ContentBlock::Text(_)));

    std::iter::once(text).chain(rest)
}

fn labeled(name: &str, content: ContentBlock, after_other: bool) -> ContentBlock {
    let gap = if after_other { "\n\n" } else { "" };

    match content {
        ContentBlock::Text(mut text) => {
            text.text = format!("{gap}[{name}] {}", text.text);
            ContentBlock::Text(text)
        }
        other => other,
    }
}

fn history(agent: &str, user: &str, updates: Vec<SessionUpdate>) -> Vec<SessionUpdate> {
    let mut agent_spoke = false;

    updates
        .into_iter()
        .map(|update| match update {
            SessionUpdate::UserMessageChunk(mut chunk) => {
                chunk.content = labeled(user, chunk.content, false);
                agent_spoke = false;
                SessionUpdate::UserMessageChunk(chunk)
            }
            SessionUpdate::AgentMessageChunk(mut chunk) => {
                if !agent_spoke {
                    chunk.content = labeled(agent, chunk.content, false);
                    agent_spoke = true;
                }
                SessionUpdate::AgentMessageChunk(chunk)
            }
            update => scoped_tool(agent, update),
        })
        .collect()
}

fn scoped_tool(agent: &str, update: SessionUpdate) -> SessionUpdate {
    match update {
        SessionUpdate::ToolCall(mut call) => {
            call.tool_call_id = scoped(agent, &call.tool_call_id);
            call.title = format!("[{agent}] {}", call.title);
            SessionUpdate::ToolCall(call)
        }
        SessionUpdate::ToolCallUpdate(mut update) => {
            update.tool_call_id = scoped(agent, &update.tool_call_id);
            if let Some(title) = update.fields.title.take() {
                update.fields.title = Some(format!("[{agent}] {title}"));
            }
            SessionUpdate::ToolCallUpdate(update)
        }
        update => update,
    }
}

fn scoped(agent: &str, id: &ToolCallId) -> ToolCallId {
    ToolCallId::new(format!("{agent}:{}", id.0))
}
