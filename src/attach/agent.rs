use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v1::schema::{
    CancelNotification, ClientCapabilities, ConfigOptionUpdate, ContentBlock, ContentChunk,
    CreateElicitationRequest, CreateElicitationResponse, CreateTerminalRequest,
    CreateTerminalResponse, ElicitationAction, ElicitationCapabilities,
    ElicitationFormCapabilities, FileSystemCapabilities, Implementation, InitializeRequest,
    InitializeResponse, KillTerminalRequest, KillTerminalResponse, ListSessionsRequest,
    LoadSessionRequest, McpServer, Meta, NewSessionRequest, PromptRequest, PromptResponse,
    ReadTextFileRequest, ReadTextFileResponse, ReleaseTerminalRequest, ReleaseTerminalResponse,
    RequestPermissionOutcome, RequestPermissionRequest, RequestPermissionResponse, SessionConfigId,
    SessionConfigOption, SessionConfigOptionValue, SessionId, SessionInfo, SessionInfoUpdate,
    SessionNotification, SessionUpdate, SetSessionConfigOptionRequest, SystemPrompt,
    TerminalOutputRequest, ToolCall, ToolCallId, WaitForTerminalExitRequest,
    WaitForTerminalExitResponse, WriteTextFileRequest, WriteTextFileResponse,
};
use agent_client_protocol::v1::{ConnectionTo, Responder};
use agent_client_protocol::{Agent, Client, DynConnectTo, Error, Handled, UntypedMessage};
use anyhow::{Context, bail};
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use tokio::sync::{Notify, oneshot};

use super::Options;
use super::local::Local;
use super::prompt::{Chat, unframe};
use super::tasks;
use crate::event::{
    AgentId, Down, Event, HumanId, Participant, ReqId, agent_names, mentions, text_of,
};
use crate::link::{self, RoomSender};

enum Ask {
    Permission(
        RequestPermissionRequest,
        Responder<RequestPermissionResponse>,
    ),
    Question(
        CreateElicitationRequest,
        Responder<CreateElicitationResponse>,
    ),
}

enum Pending {
    Permission(Responder<RequestPermissionResponse>),
    Question(Responder<CreateElicitationResponse>),
}

impl Pending {
    fn cancel(self) {
        let _ = match self {
            Self::Permission(responder) => responder.respond(RequestPermissionResponse::new(
                RequestPermissionOutcome::Cancelled,
            )),
            Self::Question(responder) => {
                responder.respond(CreateElicitationResponse::new(ElicitationAction::Cancel))
            }
        };
    }
}

type Done = Result<PromptResponse, Error>;

const PAGE_LIMIT: usize = 4 << 20;

const STEERING: &str = "_session/steering";

pub const STEERS_KEY: &str = "acp-room/steers";

pub async fn run(
    options: Options,
    harness: String,
    transport: DynConnectTo<Client>,
) -> anyhow::Result<()> {
    run_reporting(options, harness, transport, oneshot::channel().0).await
}

pub async fn run_reporting(
    options: Options,
    harness: String,
    transport: DynConnectTo<Client>,
    started: oneshot::Sender<SessionId>,
) -> anyhow::Result<()> {
    let (mut session, rx) = Session::join(&options, harness).await?;
    let local = Local::new(&options.cwd)?;
    let cwd = options.cwd;
    let load = options.session;
    let config = options.config;
    let servers = options.mcp_servers;
    let directories = options.additional_directories;
    let extra = Extra {
        meta: options.meta,
        system_prompt: options.system_prompt,
    };
    let (updates_tx, mut updates_rx) = mpsc::unbounded_channel();
    let tasks_tx = updates_tx.clone();
    let (asks_tx, asks_rx) = mpsc::unbounded_channel();
    let questions_tx = asks_tx.clone();

    Client
        .v1()
        .name("acp-room")
        .on_receive_notification(
            async move |message: UntypedMessage, cx| {
                Ok(match tasks::update(&message) {
                    Some(update) => {
                        let _ = tasks_tx.send(update);
                        Handled::Yes
                    }
                    None => Handled::No {
                        message: (message, cx),
                        retry: false,
                    },
                })
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .on_receive_notification(
            async move |notification: SessionNotification, _cx| {
                let _ = updates_tx.send(notification.update);
                Ok(())
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .on_receive_request(
            async move |request: RequestPermissionRequest, responder, _cx| {
                let _ = asks_tx.send(Ask::Permission(request, responder));
                Ok(())
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |request: CreateElicitationRequest, responder, _cx| {
                let _ = questions_tx.send(Ask::Question(request, responder));
                Ok(())
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let local = local.clone();
                async move |request: ReadTextFileRequest,
                            responder: Responder<ReadTextFileResponse>,
                            _cx| {
                    responder.respond_with_result(
                        local.read(&request).await.map(ReadTextFileResponse::new),
                    )
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let local = local.clone();
                async move |request: WriteTextFileRequest,
                            responder: Responder<WriteTextFileResponse>,
                            _cx| {
                    let written = local.write(&request).await;
                    responder.respond_with_result(written.map(|()| WriteTextFileResponse::new()))
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let local = local.clone();
                async move |request: CreateTerminalRequest,
                            responder: Responder<CreateTerminalResponse>,
                            _cx| {
                    let created = local.create_terminal(&request);
                    responder.respond_with_result(created.map(CreateTerminalResponse::new))
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let local = local.clone();
                async move |request: TerminalOutputRequest, responder, _cx| {
                    responder.respond_with_result(local.output(&request.terminal_id))
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let local = local.clone();
                async move |request: WaitForTerminalExitRequest,
                            responder: Responder<WaitForTerminalExitResponse>,
                            cx| {
                    let local = local.clone();
                    cx.spawn(async move {
                        let status = local.wait(&request.terminal_id).await;
                        responder.respond_with_result(status.map(WaitForTerminalExitResponse::new))
                    })
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let local = local.clone();
                async move |request: KillTerminalRequest,
                            responder: Responder<KillTerminalResponse>,
                            _cx| {
                    let killed = local.kill(&request.terminal_id);
                    responder.respond_with_result(killed.map(|()| KillTerminalResponse::new()))
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |request: ReleaseTerminalRequest,
                        responder: Responder<ReleaseTerminalResponse>,
                        _cx| {
                let released = local.release(&request.terminal_id);
                responder.respond_with_result(released.map(|()| ReleaseTerminalResponse::new()))
            },
            agent_client_protocol::on_receive_request!(),
        )
        .connect_with(transport, async move |cx: ConnectionTo<Agent>| {
            let (id, config, steering) =
                start_session(&cx, cwd, load, config, servers, directories, extra).await?;
            let _ = started.send(id.clone());
            session.import(&id, &mut updates_rx);
            if !config.is_empty() {
                session.room.send(configured(&session.me, config));
            }
            if steering {
                session.steering = true;
                session.room.send(steers(&session.me));
            }
            let Err(error) = session.drive(&cx, &id, rx, updates_rx, asks_rx).await;

            Err(Error::internal_error().data(format!("{error:#}")))
        })
        .await?;

    Ok(())
}

pub async fn sessions(
    transport: DynConnectTo<Client>,
    cwd: PathBuf,
) -> anyhow::Result<Vec<SessionInfo>> {
    let sessions = Client
        .v1()
        .name("acp-room")
        .connect_with(transport, async move |cx: ConnectionTo<Agent>| {
            let init = initialize(&cx).await?;
            if init.agent_capabilities.session_capabilities.list.is_none() {
                return Err(Error::invalid_request().data("this harness cannot list its sessions"));
            }

            let page = cx
                .send_request(ListSessionsRequest::new().cwd(cwd))
                .block_task()
                .await?;

            Ok(page.sessions)
        })
        .await?;

    Ok(sessions)
}

struct Extra {
    meta: Option<Meta>,
    system_prompt: Option<SystemPrompt>,
}

async fn start_session(
    cx: &ConnectionTo<Agent>,
    cwd: PathBuf,
    load: Option<SessionId>,
    config: Vec<(SessionConfigId, SessionConfigOptionValue)>,
    servers: Vec<McpServer>,
    directories: Vec<PathBuf>,
    extra: Extra,
) -> Result<(SessionId, Vec<SessionConfigOption>, bool), Error> {
    let init = initialize(cx).await?;
    let steering = init
        .meta
        .as_ref()
        .and_then(|meta| meta.get("steering"))
        .and_then(|steering| steering.get("supported"))
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let (servers, directories) = supported(&init, servers, directories);
    let advertised = init
        .agent_capabilities
        .session_capabilities
        .system_prompt
        .is_some();
    let system_prompt = extra.system_prompt.filter(|_| advertised);

    let (id, mut options) = match load {
        None => {
            let request = NewSessionRequest::new(cwd)
                .mcp_servers(servers)
                .additional_directories(directories)
                .system_prompt(system_prompt)
                .meta(extra.meta);
            let session = cx.send_request(request).block_task().await?;
            (session.session_id, session.config_options)
        }
        Some(id) => {
            if !init.agent_capabilities.load_session {
                return Err(Error::invalid_request().data("this harness cannot load sessions"));
            }
            let request = LoadSessionRequest::new(id.clone(), cwd)
                .mcp_servers(servers)
                .additional_directories(directories)
                .system_prompt(system_prompt)
                .meta(extra.meta);
            let session = cx.send_request(request).block_task().await?;
            (id, session.config_options)
        }
    };

    for (option, value) in config {
        let set = cx
            .send_request(SetSessionConfigOptionRequest::new(
                id.clone(),
                option,
                value,
            ))
            .block_task()
            .await;
        if let Ok(set) = set {
            options = Some(set.config_options);
        }
    }

    Ok((id, options.unwrap_or_default(), steering))
}

fn supported(
    init: &InitializeResponse,
    servers: Vec<McpServer>,
    directories: Vec<PathBuf>,
) -> (Vec<McpServer>, Vec<PathBuf>) {
    let capabilities = &init.agent_capabilities;
    let transports = &capabilities.mcp_capabilities;
    let servers = servers
        .into_iter()
        .filter(|server| match server {
            McpServer::Http(_) => transports.http,
            McpServer::Sse(_) => transports.sse,
            _ => true,
        })
        .collect();
    let directories = match capabilities.session_capabilities.additional_directories {
        Some(_) => directories,
        None => Vec::new(),
    };

    (servers, directories)
}

async fn initialize(cx: &ConnectionTo<Agent>) -> Result<InitializeResponse, Error> {
    let capabilities = ClientCapabilities::new()
        .fs(FileSystemCapabilities::new()
            .read_text_file(true)
            .write_text_file(true))
        .terminal(true)
        .elicitation(ElicitationCapabilities::new().form(ElicitationFormCapabilities::new()))
        .meta(tasks::capabilities());
    cx.send_request(
        InitializeRequest::new(ProtocolVersion::V1)
            .client_capabilities(capabilities)
            .client_info(Implementation::new("acp-room", env!("CARGO_PKG_VERSION"))),
    )
    .block_task()
    .await
}

struct Session {
    me: AgentId,
    owner: Option<HumanId>,
    room: RoomSender,
    chat: Chat,
    agents: HashSet<AgentId>,
    turn: Option<Turn>,
    wake: Option<HashSet<HumanId>>,
    asks: HashMap<ReqId, Pending>,
    next_ask: u64,
    commands: HashSet<String>,
    cancel: Arc<Notify>,
    steering: bool,
}

type Unsteered = (usize, HashSet<HumanId>);

struct Turn {
    starters: HashSet<HumanId>,
    upto: u64,
    text: String,
}

impl Session {
    async fn join(
        options: &Options,
        harness: String,
    ) -> anyhow::Result<(Self, UnboundedReceiver<Down>)> {
        let (room, mut rx) = link::open(&options.url, Some(0)).await?;
        room.send(Event::Join {
            who: Participant::Agent(harness),
        });

        let mut chat =
            Chat::new(options.history, options.session.clone()).with_intro(options.intro.clone());
        let mut agents = HashSet::new();
        let me = loop {
            match rx.recv().await.context("room closed before joining")? {
                Down::Envelope(envelope) => chat.record(&envelope),
                Down::Hello { present, .. } => {
                    agents = agent_names(present);
                    chat.mark_history();
                }
                Down::Joined { you } => break you.name().to_owned(),
            }
        };

        let session = Self {
            me,
            owner: options.owner.clone(),
            room,
            chat,
            agents,
            turn: None,
            wake: None,
            asks: HashMap::new(),
            next_ask: 0,
            commands: HashSet::new(),
            cancel: options.cancel.clone(),
            steering: false,
        };

        Ok((session, rx))
    }

    fn import(&mut self, id: &SessionId, updates: &mut UnboundedReceiver<SessionUpdate>) {
        let mut history: Vec<SessionUpdate> = Vec::new();
        let mut calls = HashMap::new();
        let again = self.chat.has_history(id);
        let mut commands = None;

        while let Ok(update) = updates.try_recv() {
            match update {
                SessionUpdate::AvailableCommandsUpdate(_) => commands = Some(update),
                _ if again => {}
                SessionUpdate::SessionInfoUpdate(_) => self.on_update(update),
                SessionUpdate::ToolCall(call) => fold(&mut history, &mut calls, call),
                SessionUpdate::ToolCallUpdate(update) => {
                    let earlier = calls
                        .get(&update.tool_call_id)
                        .and_then(|&at| history.get_mut(at));
                    match earlier {
                        Some(SessionUpdate::ToolCall(call)) => call.update(update.fields),
                        _ => {
                            if let Ok(call) = ToolCall::try_from(update) {
                                fold(&mut history, &mut calls, call);
                            }
                        }
                    }
                }
                SessionUpdate::UserMessageChunk(_)
                | SessionUpdate::AgentMessageChunk(_)
                | SessionUpdate::AgentThoughtChunk(_)
                    if !history.last_mut().is_some_and(|last| merge(last, &update)) =>
                {
                    history.push(update);
                }
                _ => {}
            }
        }

        for update in &mut history {
            match update {
                SessionUpdate::ToolCall(call) => crate::trim::call(call),
                SessionUpdate::UserMessageChunk(ContentChunk {
                    content: ContentBlock::Text(text),
                    ..
                }) => {
                    if let Some(typed) = unframe(&text.text) {
                        text.text = typed;
                    }
                }
                _ => {}
            }
        }

        let user = self.owner.clone().unwrap_or_else(|| "user".to_owned());
        for page in pages(history) {
            self.room.send(Event::History {
                agent: self.me.clone(),
                user: user.clone(),
                session: id.clone(),
                updates: page,
            });
        }
        if let Some(commands) = commands {
            self.on_update(commands);
        }
    }

    async fn drive(
        &mut self,
        cx: &ConnectionTo<Agent>,
        id: &SessionId,
        mut room: UnboundedReceiver<Down>,
        mut updates: UnboundedReceiver<SessionUpdate>,
        mut asks: UnboundedReceiver<Ask>,
    ) -> anyhow::Result<std::convert::Infallible> {
        let (done_tx, mut done_rx) = mpsc::unbounded_channel::<Done>();
        let (unsteered_tx, mut unsteered_rx) = mpsc::unbounded_channel::<Unsteered>();
        let cancel = self.cancel.clone();

        loop {
            self.start_turn(cx, id, &done_tx);

            tokio::select! {
                biased;
                Some(update) = updates.recv() => self.on_update(update),
                Some(ask) = asks.recv() => self.on_ask(ask),
                down = room.recv() => match down {
                    Some(down) => {
                        self.on_room(cx, id, down);
                        self.steer(cx, id, &unsteered_tx);
                    }
                    None => bail!("room connection lost"),
                },
                Some(done) = done_rx.recv() => self.on_done(done),
                Some((delivered, starters)) = unsteered_rx.recv() => {
                    self.chat.rewind(delivered);
                    self.wake.get_or_insert_default().extend(starters);
                }
                () = cancel.notified() => {
                    if self.turn.is_some() {
                        self.stop(cx, id);
                    }
                }
            }
        }
    }

    fn on_room(&mut self, cx: &ConnectionTo<Agent>, id: &SessionId, down: Down) {
        let envelope = match down {
            Down::Hello { present, .. } => {
                self.agents = agent_names(present);
                return;
            }
            Down::Joined { you } => {
                you.name().clone_into(&mut self.me);
                return;
            }
            Down::Envelope(envelope) => envelope,
        };
        self.chat.record(&envelope);

        match envelope.event {
            Event::Join {
                who: Participant::Agent(name),
            } => {
                self.agents.insert(name);
            }
            Event::Leave {
                who: Participant::Agent(name),
            } => {
                self.agents.remove(&name);
            }
            Event::Message {
                from: Participant::Human(by),
                content,
            } => self.on_message(by, &text_of(&content)),
            Event::PermissionAnswer {
                id: ask, outcome, ..
            } => {
                if let Some(Pending::Permission(responder)) = self.asks.remove(&ask) {
                    let _ = responder.respond(RequestPermissionResponse::new(outcome));
                }
            }
            Event::QuestionAnswer {
                id: ask, response, ..
            } => {
                if let Some(Pending::Question(responder)) = self.asks.remove(&ask) {
                    let _ = responder.respond(response);
                }
            }
            Event::Cancel { by } => {
                let started = self
                    .turn
                    .as_ref()
                    .is_some_and(|turn| turn.starters.contains(&by));
                if started || self.owner.as_ref() == Some(&by) {
                    self.stop(cx, id);
                }
            }
            Event::Configure {
                agent,
                option,
                value,
                ..
            } if agent == self.me => {
                let sent = cx.send_request(SetSessionConfigOptionRequest::new(
                    id.clone(),
                    option,
                    value,
                ));
                let room = self.room.clone();
                tokio::spawn(async move {
                    if let Ok(set) = sent.block_task().await {
                        room.send(configured(&agent, set.config_options));
                    }
                });
            }
            _ => {}
        }
    }

    fn on_message(&mut self, by: HumanId, text: &str) {
        if mentions(text).contains(&self.me.as_str()) {
            self.wake.get_or_insert_default().insert(by);
        }
    }

    fn on_update(&mut self, update: SessionUpdate) {
        if let SessionUpdate::AvailableCommandsUpdate(available) = &update {
            self.commands = available
                .available_commands
                .iter()
                .map(|command| command.name.clone())
                .collect();
        }
        match &update {
            SessionUpdate::AgentMessageChunk(chunk) => {
                if let (Some(turn), ContentBlock::Text(text)) = (&mut self.turn, &chunk.content) {
                    turn.text.push_str(&text.text);
                }
            }
            SessionUpdate::AgentThoughtChunk(_)
            | SessionUpdate::ToolCall(_)
            | SessionUpdate::ToolCallUpdate(_)
            | SessionUpdate::SessionInfoUpdate(_)
            | SessionUpdate::AvailableCommandsUpdate(_)
            | SessionUpdate::ConfigOptionUpdate(_) => {}
            _ => return,
        }

        self.room.send(Event::AgentUpdate {
            agent: self.me.clone(),
            update,
        });
    }

    fn on_ask(&mut self, ask: Ask) {
        let mut to = self
            .turn
            .as_ref()
            .map_or_else(Vec::new, |turn| turn.starters.iter().cloned().collect());
        if let Some(owner) = &self.owner
            && !to.contains(owner)
        {
            to.push(owner.clone());
        }

        let nobody = to.is_empty();
        let id = format!("{}-{}", self.me, self.next_ask);
        let agent = self.me.clone();
        let (event, pending) = match ask {
            Ask::Permission(req, responder) => (
                Event::PermissionAsk {
                    id: id.clone(),
                    agent,
                    to,
                    req,
                },
                Pending::Permission(responder),
            ),
            Ask::Question(req, responder) => (
                Event::QuestionAsk {
                    id: id.clone(),
                    agent,
                    to,
                    req,
                },
                Pending::Question(responder),
            ),
        };

        if nobody {
            pending.cancel();
            return;
        }

        self.next_ask += 1;
        self.asks.insert(id, pending);
        self.room.send(event);
    }

    fn on_done(&mut self, done: Done) {
        let Some(turn) = self.turn.take() else {
            return;
        };
        self.cancel_asks();

        let (stop, text) = match done {
            Ok(response) => (Some(response.stop_reason), turn.text),
            Err(error) => (
                None,
                format!("{}\n\nerror: {error}", turn.text).trim().to_owned(),
            ),
        };
        if !text.is_empty() {
            self.room.send(Event::Message {
                from: Participant::Agent(self.me.clone()),
                content: vec![text.into()],
            });
        }
        self.room.send(Event::TurnEnd {
            agent: self.me.clone(),
            stop,
            upto: turn.upto,
        });
    }

    fn start_turn(
        &mut self,
        cx: &ConnectionTo<Agent>,
        id: &SessionId,
        done: &UnboundedSender<Done>,
    ) {
        if self.turn.is_some() {
            return;
        }
        let Some(starters) = self.wake.take() else {
            return;
        };

        let prompt = self
            .chat
            .command(&self.me, &self.commands)
            .unwrap_or_else(|| self.chat.compose(&self.me));
        self.turn = Some(Turn {
            starters,
            upto: self.chat.last_seq(),
            text: String::new(),
        });

        let sent = cx.send_request(PromptRequest::new(id.clone(), prompt));
        let done = done.clone();
        tokio::spawn(async move {
            let _ = done.send(sent.block_task().await);
        });
    }

    fn steer(
        &mut self,
        cx: &ConnectionTo<Agent>,
        id: &SessionId,
        unsteered: &UnboundedSender<Unsteered>,
    ) {
        if !self.steering
            || self.turn.is_none()
            || self.wake.is_none()
            || self
                .chat
                .pending_command(&self.me, &self.commands)
                .is_some()
        {
            return;
        }
        let (Some(turn), Some(starters)) = (self.turn.as_mut(), self.wake.take()) else {
            return;
        };

        let delivered = self.chat.delivered();
        let prompt = self.chat.compose(&self.me);
        turn.starters.extend(starters.iter().cloned());
        turn.upto = self.chat.last_seq();
        let params = serde_json::json!({
            "sessionId": id,
            "prompt": prompt,
            "_meta": { "steering": { "idleBehavior": "promptRequired" } },
        });
        let request = match UntypedMessage::new(STEERING, params) {
            Ok(request) => request,
            Err(_) => {
                let _ = unsteered.send((delivered, starters));
                return;
            }
        };

        let sent = cx.send_request(request);
        let unsteered = unsteered.clone();
        tokio::spawn(async move {
            let outcome = sent.block_task().await;
            let taken = outcome.as_ref().is_ok_and(|reply| {
                matches!(
                    reply["outcome"].as_str(),
                    Some("injected" | "startedNewTurn")
                )
            });
            if !taken {
                let _ = unsteered.send((delivered, starters));
            }
        });
    }

    fn stop(&mut self, cx: &ConnectionTo<Agent>, id: &SessionId) {
        let _ = cx.send_notification(CancelNotification::new(id.clone()));
        self.cancel_asks();
    }

    fn cancel_asks(&mut self) {
        for (_, pending) in self.asks.drain() {
            pending.cancel();
        }
    }
}

fn steers(agent: &str) -> Event {
    let mut meta = Meta::new();
    meta.insert(STEERS_KEY.to_owned(), serde_json::Value::Bool(true));

    Event::AgentUpdate {
        agent: agent.to_owned(),
        update: SessionUpdate::SessionInfoUpdate(SessionInfoUpdate::new().meta(meta)),
    }
}

fn configured(agent: &str, options: Vec<SessionConfigOption>) -> Event {
    Event::AgentUpdate {
        agent: agent.to_owned(),
        update: SessionUpdate::ConfigOptionUpdate(ConfigOptionUpdate::new(options)),
    }
}

fn fold(history: &mut Vec<SessionUpdate>, calls: &mut HashMap<ToolCallId, usize>, call: ToolCall) {
    match calls.get(&call.tool_call_id) {
        Some(&at) => history[at] = SessionUpdate::ToolCall(call),
        None => {
            calls.insert(call.tool_call_id.clone(), history.len());
            history.push(SessionUpdate::ToolCall(call));
        }
    }
}

fn merge(last: &mut SessionUpdate, next: &SessionUpdate) -> bool {
    let (last, next) = match (last, next) {
        (SessionUpdate::UserMessageChunk(last), SessionUpdate::UserMessageChunk(next))
        | (SessionUpdate::AgentMessageChunk(last), SessionUpdate::AgentMessageChunk(next))
        | (SessionUpdate::AgentThoughtChunk(last), SessionUpdate::AgentThoughtChunk(next))
            if last.message_id == next.message_id =>
        {
            (&mut last.content, &next.content)
        }
        _ => return false,
    };
    let (ContentBlock::Text(last), ContentBlock::Text(next)) = (last, next) else {
        return false;
    };

    last.text.push_str(&next.text);
    true
}

fn pages(history: Vec<SessionUpdate>) -> Vec<Vec<SessionUpdate>> {
    let mut pages: Vec<Vec<SessionUpdate>> = Vec::new();
    let mut size = PAGE_LIMIT;

    for update in history {
        let bytes = serde_json::to_vec(&update).map_or(0, |bytes| bytes.len());
        size += bytes;
        if size > PAGE_LIMIT {
            pages.push(Vec::new());
            size = bytes;
        }
        if let Some(page) = pages.last_mut() {
            page.push(update);
        }
    }

    pages
}
