use std::collections::{HashMap, HashSet};

use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v1::schema::{
    CancelNotification, ClientCapabilities, ContentBlock, CreateTerminalRequest,
    CreateTerminalResponse, FileSystemCapabilities, Implementation, InitializeRequest,
    KillTerminalRequest, KillTerminalResponse, NewSessionRequest, PromptRequest, PromptResponse,
    ReadTextFileRequest, ReadTextFileResponse, ReleaseTerminalRequest, ReleaseTerminalResponse,
    RequestPermissionOutcome, RequestPermissionRequest, RequestPermissionResponse, SessionId,
    SessionNotification, SessionUpdate, TerminalOutputRequest, WaitForTerminalExitRequest,
    WaitForTerminalExitResponse, WriteTextFileRequest, WriteTextFileResponse,
};
use agent_client_protocol::v1::{ConnectionTo, Responder};
use agent_client_protocol::{Agent, Client, DynConnectTo, Error};
use anyhow::{Context, bail};
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};

use super::Options;
use super::local::Local;
use super::prompt::Chat;
use crate::event::{
    AgentId, Down, Event, HumanId, Participant, ReqId, agent_names, mentions, text_of,
};
use crate::link::{self, RoomSender};

struct Ask {
    request: RequestPermissionRequest,
    responder: Responder<RequestPermissionResponse>,
}

type Done = Result<PromptResponse, Error>;

pub async fn run(
    options: Options,
    harness: String,
    transport: DynConnectTo<Client>,
) -> anyhow::Result<()> {
    let (mut session, rx) = Session::join(&options, harness).await?;
    let local = Local::new(&options.cwd)?;
    let cwd = options.cwd;
    let (updates_tx, updates_rx) = mpsc::unbounded_channel();
    let (asks_tx, asks_rx) = mpsc::unbounded_channel();

    Client
        .v1()
        .name("acp-room")
        .on_receive_notification(
            async move |notification: SessionNotification, _cx| {
                let _ = updates_tx.send(notification.update);
                Ok(())
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .on_receive_request(
            async move |request: RequestPermissionRequest, responder, _cx| {
                let _ = asks_tx.send(Ask { request, responder });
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
            let id = start_session(&cx, cwd).await?;
            let Err(error) = session.drive(&cx, &id, rx, updates_rx, asks_rx).await;

            Err(Error::internal_error().data(format!("{error:#}")))
        })
        .await?;

    Ok(())
}

async fn start_session(
    cx: &ConnectionTo<Agent>,
    cwd: std::path::PathBuf,
) -> Result<SessionId, Error> {
    let capabilities = ClientCapabilities::new()
        .fs(FileSystemCapabilities::new()
            .read_text_file(true)
            .write_text_file(true))
        .terminal(true);
    cx.send_request(
        InitializeRequest::new(ProtocolVersion::V1)
            .client_capabilities(capabilities)
            .client_info(Implementation::new("acp-room", env!("CARGO_PKG_VERSION"))),
    )
    .block_task()
    .await?;

    let session = cx
        .send_request(NewSessionRequest::new(cwd))
        .block_task()
        .await?;

    Ok(session.session_id)
}

struct Session {
    me: AgentId,
    owner: Option<HumanId>,
    room: RoomSender,
    chat: Chat,
    agents: HashSet<AgentId>,
    turn: Option<Turn>,
    wake: Option<HashSet<HumanId>>,
    asks: HashMap<ReqId, Responder<RequestPermissionResponse>>,
    next_ask: u64,
}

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

        let mut chat = Chat::new(options.history);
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
        };

        Ok((session, rx))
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

        loop {
            self.start_turn(cx, id, &done_tx);

            tokio::select! {
                biased;
                Some(update) = updates.recv() => self.on_update(update),
                Some(ask) = asks.recv() => self.on_ask(ask),
                down = room.recv() => match down {
                    Some(down) => self.on_room(cx, id, down),
                    None => bail!("room connection lost"),
                },
                Some(done) = done_rx.recv() => self.on_done(done),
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
                if let Some(responder) = self.asks.remove(&ask) {
                    let _ = responder.respond(RequestPermissionResponse::new(outcome));
                }
            }
            Event::Cancel { by } => {
                let started = self
                    .turn
                    .as_ref()
                    .is_some_and(|turn| turn.starters.contains(&by));
                if started || self.owner.as_ref() == Some(&by) {
                    let _ = cx.send_notification(CancelNotification::new(id.clone()));
                    self.cancel_asks();
                }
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
        match &update {
            SessionUpdate::AgentMessageChunk(chunk) => {
                if let (Some(turn), ContentBlock::Text(text)) = (&mut self.turn, &chunk.content) {
                    turn.text.push_str(&text.text);
                }
            }
            SessionUpdate::AgentThoughtChunk(_)
            | SessionUpdate::ToolCall(_)
            | SessionUpdate::ToolCallUpdate(_)
            | SessionUpdate::SessionInfoUpdate(_) => {}
            _ => return,
        }

        self.room.send(Event::AgentUpdate {
            agent: self.me.clone(),
            update,
        });
    }

    fn on_ask(&mut self, Ask { request, responder }: Ask) {
        let mut to = self
            .turn
            .as_ref()
            .map_or_else(Vec::new, |turn| turn.starters.iter().cloned().collect());
        if let Some(owner) = &self.owner
            && !to.contains(owner)
        {
            to.push(owner.clone());
        }

        if to.is_empty() {
            let _ = responder.respond(RequestPermissionResponse::new(
                RequestPermissionOutcome::Cancelled,
            ));
            return;
        }

        let id = format!("{}-{}", self.me, self.next_ask);
        self.next_ask += 1;
        self.asks.insert(id.clone(), responder);
        self.room.send(Event::PermissionAsk {
            id,
            agent: self.me.clone(),
            to,
            req: request,
        });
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

        let prompt = self.chat.compose(&self.me);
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

    fn cancel_asks(&mut self) {
        for (_, responder) in self.asks.drain() {
            let _ = responder.respond(RequestPermissionResponse::new(
                RequestPermissionOutcome::Cancelled,
            ));
        }
    }
}
