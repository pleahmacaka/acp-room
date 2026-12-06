use std::path::PathBuf;
use std::time::Duration;

use acp_room::event::{Down, Envelope, Event, Participant};
use acp_room::link::{self, RoomSender};
use tokio::net::TcpListener;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::task::JoinHandle;
use uuid::Uuid;

pub const WAIT: Duration = Duration::from_secs(10);

pub struct Server {
    pub base: String,
    pub task: JoinHandle<anyhow::Result<()>>,
}

impl Server {
    pub fn url(&self, room: &str) -> String {
        link::room_url(&self.base, room)
    }

    pub fn new_room(&self) -> String {
        self.url(&Uuid::new_v4().to_string())
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub async fn server(data: Option<PathBuf>) -> Server {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("ws://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(acp_room::serve::serve(listener, data));

    Server { base, task }
}

pub struct Member {
    pub name: String,
    pub tx: RoomSender,
    pub rx: UnboundedReceiver<Down>,
}

pub async fn join(url: &str, who: Participant) -> Member {
    let (tx, mut rx) = link::open(url, None).await.unwrap();
    tx.send(Event::Join { who });

    let name = loop {
        if let Down::Joined { you } = recv(&mut rx).await {
            break you.name().to_owned();
        }
    };

    Member { name, tx, rx }
}

pub async fn recv(rx: &mut UnboundedReceiver<Down>) -> Down {
    tokio::time::timeout(WAIT, rx.recv())
        .await
        .expect("timed out waiting for the room")
        .expect("room closed")
}

pub async fn until(rx: &mut UnboundedReceiver<Down>, wanted: impl Fn(&Event) -> bool) -> Envelope {
    loop {
        if let Down::Envelope(envelope) = recv(rx).await
            && wanted(&envelope.event)
        {
            return *envelope;
        }
    }
}

pub fn human(name: &str) -> Participant {
    Participant::Human(name.to_owned())
}

pub fn agent(name: &str) -> Participant {
    Participant::Agent(name.to_owned())
}

pub fn say(from: Participant, text: &str) -> Event {
    Event::Message {
        from,
        content: vec![text.into()],
    }
}
