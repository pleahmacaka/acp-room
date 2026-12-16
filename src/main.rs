use std::path::PathBuf;

use acp_room::attach;
use acp_room::connect::{self, TurnPolicy};
use acp_room::link;
use agent_client_protocol::Stdio;
use agent_client_protocol::v1::schema::SessionId;
use anyhow::Context;
use clap::builder::{PossibleValuesParser, TypedValueParser};
use clap::{Args, Parser, Subcommand};
use tackroom::{Api, Endpoint};
use tokio::net::TcpListener;

#[derive(Parser)]
#[command(
    name = "room",
    version,
    about = "Shared chat rooms for people, ACP clients and coding agents"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    #[command(about = "Host rooms at ws://<addr>")]
    Serve {
        addr: String,
        #[arg(long, help = "Keep each room's log in <data>/<room>.jsonl")]
        data: Option<PathBuf>,
    },
    #[command(about = "List the rooms on a server")]
    List { url: String },
    #[command(
        about = "Run as a stdio ACP agent for an ACP client such as Zed; each session is a room"
    )]
    Connect {
        url: String,
        #[arg(long, help = "Your name in the room")]
        name: Option<String>,
        #[arg(long, value_enum, default_value_t = TurnPolicy::Wait)]
        turn: TurnPolicy,
    },
    #[command(about = "List a harness's earlier sessions in the current directory")]
    Sessions {
        #[arg(long)]
        harness: String,
        #[arg(long, help = "Use the portable install in this directory")]
        portable: Option<PathBuf>,
        #[arg(
            long,
            help = "Directory the sessions ran in [default: current directory]"
        )]
        cwd: Option<PathBuf>,
    },
    #[command(about = "Join a coding agent harness to a room")]
    Attach {
        url: String,
        #[arg(help = "Room id, as `room list` shows it")]
        room: String,
        #[arg(long)]
        harness: String,
        #[arg(long, help = "Use the portable install in this directory")]
        portable: Option<PathBuf>,
        #[arg(
            long,
            help = "Your name in the room; you also answer this agent's permission requests"
        )]
        owner: Option<String>,
        #[arg(
            long,
            help = "Directory the agent works in [default: current directory]"
        )]
        cwd: Option<PathBuf>,
        #[arg(
            long,
            default_value_t = 50,
            help = "Earlier messages to show the agent when it joins"
        )]
        history: usize,
        #[arg(
            long,
            help = "Continue this earlier session, as `room sessions` shows it"
        )]
        session: Option<String>,
        #[command(flatten)]
        endpoint: EndpointArgs,
    },
}

#[derive(Args)]
struct EndpointArgs {
    #[arg(long, value_parser = api_arg(), requires_all = ["base_url", "api_key", "model"])]
    api: Option<Api>,
    #[arg(long, requires = "api")]
    base_url: Option<String>,
    #[arg(long, requires = "api")]
    api_key: Option<String>,
    #[arg(long, requires = "api")]
    model: Option<String>,
}

impl EndpointArgs {
    fn into_endpoint(self) -> Option<(Api, Endpoint)> {
        let (Some(api), Some(base_url), Some(api_key), Some(model)) =
            (self.api, self.base_url, self.api_key, self.model)
        else {
            return None;
        };

        Some((
            api,
            Endpoint {
                base_url,
                api_key,
                model,
            },
        ))
    }
}

fn api_arg() -> impl TypedValueParser<Value = Api> {
    PossibleValuesParser::new(Api::ALL.map(Api::name)).try_map(|name| {
        Api::ALL
            .into_iter()
            .find(|api| api.name() == name)
            .ok_or("unknown api")
    })
}

fn detect(harness: &str, portable: Option<PathBuf>) -> anyhow::Result<tackroom::Detected> {
    match portable {
        Some(dir) => {
            let found =
                tackroom::harness(harness).with_context(|| format!("unknown harness {harness}"))?;
            Ok(tackroom::open(found, &dir)?)
        }
        None => attach::find(harness),
    }
}

fn absolute(cwd: Option<PathBuf>) -> std::io::Result<PathBuf> {
    cwd.map_or_else(std::env::current_dir, std::path::absolute)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    match Cli::parse().command {
        Command::Serve { addr, data } => {
            let listener = TcpListener::bind(&addr).await?;
            eprintln!("serving rooms on ws://{}", listener.local_addr()?);
            acp_room::serve::serve(listener, data).await
        }
        Command::List { url } => {
            for room in link::rooms(&url).await? {
                println!("{}  {}", room.id, room.title.unwrap_or_default());
            }
            Ok(())
        }
        Command::Connect { url, name, turn } => {
            let name = name
                .or_else(|| std::env::var("USERNAME").ok())
                .or_else(|| std::env::var("USER").ok())
                .unwrap_or_else(|| "guest".to_owned());
            connect::run(connect::Options { url, name, turn }, Stdio::new()).await
        }
        Command::Sessions {
            harness,
            portable,
            cwd,
        } => {
            let transport = attach::spawnable(&detect(&harness, portable)?)?;
            for session in attach::sessions(transport, absolute(cwd)?).await? {
                println!(
                    "{}  {}",
                    session.session_id.0,
                    session.title.unwrap_or_default()
                );
            }
            Ok(())
        }
        Command::Attach {
            url,
            room,
            harness,
            portable,
            owner,
            cwd,
            history,
            session,
            endpoint,
        } => {
            let mut detected = detect(&harness, portable)?;
            if let Some((api, endpoint)) = endpoint.into_endpoint() {
                detected.install.set_endpoint(api, &endpoint)?;
            }

            let options = attach::Options {
                url: link::room_url(&url, &room),
                owner,
                cwd: absolute(cwd)?,
                history,
                session: session.map(SessionId::new),
                config: Vec::new(),
                mcp_servers: Vec::new(),
                additional_directories: Vec::new(),
                meta: None,
                system_prompt: None,
                intro: None,
                cancel: Default::default(),
            };
            let transport = attach::spawnable(&detected)?;
            attach::run(options, harness, transport).await
        }
    }
}
