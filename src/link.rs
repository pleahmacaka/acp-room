use std::time::Duration;

use futures_util::stream::SplitSink;
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

use crate::event::{Down, Event, RoomInfo};

const RECONNECT_TRIES: u32 = 60;

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type Sink = SplitSink<Socket, Message>;

#[derive(Clone)]
pub struct RoomSender(UnboundedSender<Event>);

impl RoomSender {
    pub fn send(&self, event: Event) {
        let _ = self.0.send(event);
    }
}

pub async fn open(
    url: &str,
    since: Option<u64>,
) -> anyhow::Result<(RoomSender, UnboundedReceiver<Down>)> {
    let (socket, _) = tokio_tungstenite::connect_async(with_since(url, since)).await?;
    let (up_tx, up_rx) = mpsc::unbounded_channel();
    let (down_tx, down_rx) = mpsc::unbounded_channel();

    let link = Link {
        url: url.to_owned(),
        last_seq: since,
        join: None,
        unsent: None,
        up: up_rx,
        down: down_tx,
    };
    tokio::spawn(link.run(socket));

    Ok((RoomSender(up_tx), down_rx))
}

struct Link {
    url: String,
    last_seq: Option<u64>,
    join: Option<Event>,
    unsent: Option<Event>,
    up: UnboundedReceiver<Event>,
    down: UnboundedSender<Down>,
}

enum Flow {
    Reconnect,
    Stop,
}

impl Link {
    async fn run(mut self, mut socket: Socket) {
        while matches!(self.pump(socket).await, Flow::Reconnect) {
            match reconnect(&self.url, self.last_seq).await {
                Some(fresh) => socket = fresh,
                None => return,
            }
        }
    }

    async fn pump(&mut self, socket: Socket) -> Flow {
        let (mut sink, mut stream) = socket.split();

        if let Some(join) = &self.join
            && send(&mut sink, join).await.is_err()
        {
            return Flow::Reconnect;
        }
        if let Some(event) = &self.unsent {
            if send(&mut sink, event).await.is_err() {
                return Flow::Reconnect;
            }
            self.unsent = None;
        }

        loop {
            tokio::select! {
                event = self.up.recv() => {
                    let Some(event) = event else {
                        let _ = sink.close().await;
                        return Flow::Stop;
                    };
                    if matches!(event, Event::Join { .. }) {
                        self.join = Some(event.clone());
                    }
                    if send(&mut sink, &event).await.is_err() {
                        self.unsent = Some(event);
                        return Flow::Reconnect;
                    }
                }
                message = stream.next() => {
                    let text = match message {
                        Some(Ok(Message::Text(text))) => text,
                        Some(Ok(Message::Close(_)) | Err(_)) | None => return Flow::Reconnect,
                        Some(Ok(_)) => continue,
                    };
                    let Ok(frame) = serde_json::from_str::<Down>(&text) else {
                        continue;
                    };
                    match &frame {
                        Down::Hello { seq, .. } if self.last_seq.is_none() => {
                            self.last_seq = Some(*seq);
                        }
                        Down::Envelope(envelope) => self.last_seq = Some(envelope.seq),
                        _ => {}
                    }
                    if self.down.send(frame).is_err() {
                        return Flow::Stop;
                    }
                }
            }
        }
    }
}

async fn send(sink: &mut Sink, event: &Event) -> anyhow::Result<()> {
    sink.send(Message::text(serde_json::to_string(event)?))
        .await?;

    Ok(())
}

async fn reconnect(url: &str, since: Option<u64>) -> Option<Socket> {
    for _ in 0..RECONNECT_TRIES {
        tokio::time::sleep(Duration::from_secs(1)).await;

        if let Ok((socket, _)) = tokio_tungstenite::connect_async(with_since(url, since)).await {
            return Some(socket);
        }
    }

    None
}

fn with_since(url: &str, since: Option<u64>) -> String {
    match since {
        Some(seq) if url.contains('?') => format!("{url}&since={seq}"),
        Some(seq) => format!("{url}?since={seq}"),
        None => url.to_owned(),
    }
}

#[must_use]
pub fn room_url(server: &str, id: &str) -> String {
    format!("{}/{id}", server.trim_end_matches('/'))
}

pub async fn rooms(server: &str) -> anyhow::Result<Vec<RoomInfo>> {
    let (mut socket, _) = tokio_tungstenite::connect_async(server).await?;

    while let Some(message) = socket.next().await {
        if let Message::Text(text) = message? {
            return Ok(serde_json::from_str(&text)?);
        }
    }

    anyhow::bail!("server closed without listing rooms")
}
