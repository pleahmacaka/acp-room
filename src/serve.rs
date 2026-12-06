use std::cmp::Reverse;
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use agent_client_protocol::schema::MaybeUndefined;
use anyhow::Context;
use futures_util::{SinkExt, StreamExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::{self, Sender};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request};
use tokio_tungstenite::tungstenite::http::StatusCode;
use uuid::Uuid;

use crate::event::{Down, Envelope, Event, Participant, RoomInfo};
use crate::lock;

const SUBSCRIBER_BUFFER: usize = 4096;

type Shared<T> = Arc<Mutex<T>>;

pub async fn serve(listener: TcpListener, data: Option<PathBuf>) -> anyhow::Result<()> {
    let rooms = match data.clone() {
        Some(dir) => tokio::task::spawn_blocking(move || load(&dir)).await??,
        None => HashMap::new(),
    };

    let server = Arc::new(Server {
        rooms: Mutex::new(rooms),
        data,
        next_conn: AtomicU64::new(0),
    });

    loop {
        let (stream, _) = listener.accept().await?;
        let server = server.clone();

        tokio::spawn(async move {
            if let Err(error) = server.handle(stream).await {
                eprintln!("connection closed: {error}");
            }
        });
    }
}

fn load(dir: &Path) -> anyhow::Result<HashMap<String, Shared<Room>>> {
    fs::create_dir_all(dir)?;
    let mut rooms = HashMap::new();

    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.extension().is_none_or(|ext| ext != "jsonl") {
            continue;
        }
        let Some(id) = path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .and_then(room_id)
        else {
            continue;
        };

        let log = read_log(&path).with_context(|| format!("reading {}", path.display()))?;
        let room = Room::new(log, Some(append(&path)?));
        rooms.insert(id, Arc::new(Mutex::new(room)));
    }

    Ok(rooms)
}

fn read_log(path: &Path) -> anyhow::Result<Vec<Envelope>> {
    let mut log = Vec::new();

    for (number, line) in BufReader::new(File::open(path)?).lines().enumerate() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let envelope =
            serde_json::from_str(&line).with_context(|| format!("line {}", number + 1))?;
        log.push(envelope);
    }

    Ok(log)
}

struct Server {
    rooms: Mutex<HashMap<String, Shared<Room>>>,
    data: Option<PathBuf>,
    next_conn: AtomicU64,
}

enum Target {
    List,
    Room { id: String, since: Option<u64> },
}

impl Server {
    async fn handle(&self, stream: TcpStream) -> anyhow::Result<()> {
        let mut target = None;
        let ws = tokio_tungstenite::accept_hdr_async(stream, |request: &Request, response| {
            target = Some(self.target(request.uri().path(), request.uri().query())?);

            Ok(response)
        })
        .await?;

        match target {
            Some(Target::Room { id, since }) => self.join(ws, &id, since).await,
            Some(Target::List) => self.list(ws).await,
            None => Ok(()),
        }
    }

    async fn join(
        &self,
        ws: WebSocketStream<TcpStream>,
        id: &str,
        since: Option<u64>,
    ) -> anyhow::Result<()> {
        let room = self.room(id)?;
        let conn = self.next_conn.fetch_add(1, Ordering::Relaxed);
        let (tx, mut rx) = mpsc::channel(SUBSCRIBER_BUFFER);
        lock(&room).subscribe(conn, since, tx);

        let (mut sink, mut stream) = ws.split();
        let mut writer = tokio::spawn(async move {
            while let Some(down) = rx.recv().await {
                let text = serde_json::to_string(&down)?;
                sink.send(Message::text(text)).await?;
            }
            sink.close().await?;

            anyhow::Ok(())
        });

        let mut identity = None;
        loop {
            tokio::select! {
                message = stream.next() => match message {
                    Some(Ok(Message::Text(text))) => {
                        if let Ok(event) = serde_json::from_str::<Event>(&text) {
                            lock(&room).receive(conn, &mut identity, event)?;
                        }
                    }
                    Some(Ok(Message::Close(_)) | Err(_)) | None => break,
                    Some(Ok(_)) => {}
                },
                _ = &mut writer => break,
            }
        }

        lock(&room).disconnect(conn, identity)?;
        writer.abort();

        Ok(())
    }

    fn target(&self, path: &str, query: Option<&str>) -> Result<Target, ErrorResponse> {
        let path = path.trim_matches('/');
        if path.is_empty() {
            return Ok(Target::List);
        }

        let id = room_id(path)
            .ok_or_else(|| reject(StatusCode::BAD_REQUEST, "room id must be a UUID"))?;
        let since = query
            .into_iter()
            .flat_map(|query| query.split('&'))
            .find_map(|pair| pair.strip_prefix("since="))
            .and_then(|value| value.parse().ok());

        if since.is_some() && !lock(&self.rooms).contains_key(&id) {
            return Err(reject(StatusCode::NOT_FOUND, "no such room"));
        }

        Ok(Target::Room { id, since })
    }

    async fn list(&self, mut ws: WebSocketStream<TcpStream>) -> anyhow::Result<()> {
        let mut rooms = lock(&self.rooms)
            .iter()
            .map(|(id, room)| lock(room).info(id))
            .collect::<Vec<_>>();
        rooms.sort_by_key(|(updated_at, _)| Reverse(*updated_at));

        let rooms: Vec<RoomInfo> = rooms.into_iter().map(|(_, info)| info).collect();
        ws.send(Message::text(serde_json::to_string(&rooms)?))
            .await?;
        ws.close(None).await?;

        Ok(())
    }

    fn room(&self, id: &str) -> io::Result<Shared<Room>> {
        let mut rooms = lock(&self.rooms);
        if let Some(room) = rooms.get(id) {
            return Ok(room.clone());
        }

        let file = match &self.data {
            Some(dir) => Some(append(&dir.join(format!("{id}.jsonl")))?),
            None => None,
        };
        let room = Arc::new(Mutex::new(Room::new(Vec::new(), file)));
        rooms.insert(id.to_owned(), room.clone());

        Ok(room)
    }
}

struct Room {
    log: Vec<Envelope>,
    seq: u64,
    updated_at: i64,
    title: Option<String>,
    present: Vec<Participant>,
    subscribers: Vec<(u64, Sender<Down>)>,
    file: Option<File>,
}

impl Room {
    fn new(log: Vec<Envelope>, file: Option<File>) -> Self {
        let mut title = None;
        for envelope in &log {
            apply_title(&mut title, envelope.event.title());
        }

        Self {
            seq: log.last().map_or(0, |envelope| envelope.seq),
            updated_at: log.last().map_or(0, |envelope| envelope.at),
            title,
            log,
            present: Vec::new(),
            subscribers: Vec::new(),
            file,
        }
    }

    fn info(&self, id: &str) -> (i64, RoomInfo) {
        let info = RoomInfo {
            id: id.to_owned(),
            title: self.title.clone(),
        };

        (self.updated_at, info)
    }

    fn subscribe(&mut self, conn: u64, since: Option<u64>, tx: Sender<Down>) {
        let replay = since
            .map(|since| self.log.iter().filter(move |envelope| envelope.seq > since))
            .into_iter()
            .flatten()
            .map(|envelope| Down::Envelope(Box::new(envelope.clone())));
        let hello = Down::Hello {
            present: self.present.clone(),
            seq: self.seq,
        };

        if replay.chain([hello]).all(|down| tx.try_send(down).is_ok()) {
            self.subscribers.push((conn, tx));
        }
    }

    fn receive(
        &mut self,
        conn: u64,
        identity: &mut Option<Participant>,
        event: Event,
    ) -> anyhow::Result<()> {
        match event {
            Event::Join { who } if identity.is_none() => {
                let who = who.renamed(self.free_name(who.name()));
                self.present.push(who.clone());
                *identity = Some(who.clone());

                self.send_to(conn, &Down::Joined { you: who.clone() });
                self.publish(Event::Join { who })
            }
            Event::Join { .. } => Ok(()),
            Event::Leave { .. } => self.disconnect(conn, identity.take()),
            event if identity.as_ref().is_some_and(|who| event.is_from(who)) => self.publish(event),
            _ => Ok(()),
        }
    }

    fn disconnect(&mut self, conn: u64, identity: Option<Participant>) -> anyhow::Result<()> {
        self.subscribers.retain(|(id, _)| *id != conn);

        match identity {
            Some(who) => {
                self.present.retain(|present| *present != who);
                self.publish(Event::Leave { who })
            }
            None => Ok(()),
        }
    }

    fn publish(&mut self, event: Event) -> anyhow::Result<()> {
        self.seq += 1;
        let envelope = Envelope {
            seq: self.seq,
            at: now_millis(),
            event,
        };

        self.updated_at = envelope.at;
        apply_title(&mut self.title, envelope.event.title());

        if envelope.event.is_stored() {
            // stored before fan-out so no subscriber sees an event a crash could lose
            if let Some(file) = &mut self.file {
                let mut line = serde_json::to_vec(&envelope)?;
                line.push(b'\n');
                file.write_all(&line)?;
            }
            self.log.push(envelope.clone());
        }

        self.subscribers.retain(|(_, tx)| {
            tx.try_send(Down::Envelope(Box::new(envelope.clone())))
                .is_ok()
        });

        Ok(())
    }

    fn send_to(&mut self, conn: u64, down: &Down) {
        self.subscribers
            .retain(|(id, tx)| *id != conn || tx.try_send(down.clone()).is_ok());
    }

    fn free_name(&self, base: &str) -> String {
        let taken = |name: &str| self.present.iter().any(|who| who.name() == name);

        if !taken(base) {
            return base.to_owned();
        }

        (2..=self.present.len() + 1)
            .map(|n| format!("{base}-{n}"))
            .find(|name| !taken(name))
            .unwrap_or_else(|| format!("{base}-{}", self.present.len() + 2))
    }
}

fn append(path: &Path) -> io::Result<File> {
    OpenOptions::new().create(true).append(true).open(path)
}

fn room_id(text: &str) -> Option<String> {
    Uuid::parse_str(text)
        .ok()
        .map(|id| id.hyphenated().to_string())
}

fn apply_title(title: &mut Option<String>, update: MaybeUndefined<String>) {
    match update {
        MaybeUndefined::Value(value) => *title = Some(value),
        MaybeUndefined::Null => *title = None,
        MaybeUndefined::Undefined => {}
    }
}

fn reject(status: StatusCode, reason: &str) -> ErrorResponse {
    let mut response = ErrorResponse::new(Some(reason.to_owned()));
    *response.status_mut() = status;

    response
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
        })
}
