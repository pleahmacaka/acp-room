mod agent;
pub mod local;
pub mod prompt;
mod tasks;

use std::path::PathBuf;
use std::sync::Arc;

use agent_client_protocol::v1::schema::{
    McpServer, Meta, SessionConfigId, SessionConfigOptionValue, SessionId, SystemPrompt,
};
use agent_client_protocol::{AcpAgent, AcpAgentConfig, Client, DynConnectTo};
use anyhow::Context;
use tokio::sync::Notify;

pub use agent::{STEERS_KEY, run, run_reporting, sessions};
pub use tasks::TASK_KEY;

use crate::event::HumanId;

#[derive(Debug, Clone)]
pub struct Options {
    pub url: String,
    pub owner: Option<HumanId>,
    pub cwd: PathBuf,
    pub history: usize,
    pub session: Option<SessionId>,
    pub config: Vec<(SessionConfigId, SessionConfigOptionValue)>,
    pub mcp_servers: Vec<McpServer>,
    pub additional_directories: Vec<PathBuf>,
    pub meta: Option<Meta>,
    pub system_prompt: Option<SystemPrompt>,
    pub intro: Option<String>,
    pub cancel: Arc<Notify>,
}

pub fn find(id: &str) -> anyhow::Result<tackroom::Detected> {
    let harness = tackroom::harness(id).with_context(|| format!("unknown harness {id}"))?;

    tackroom::scan([harness])
        .into_iter()
        .find(|detected| detected.acp_command().is_some())
        .with_context(|| format!("no {id} install that can run over ACP"))
}

pub fn spawnable(detected: &tackroom::Detected) -> anyhow::Result<DynConnectTo<Client>> {
    let command = detected
        .acp_command()
        .with_context(|| format!("{} cannot run over ACP", detected.install.harness.id))?;

    let mut config = AcpAgentConfig::new(command.get_program()).args(
        command
            .get_args()
            .map(|arg| arg.to_string_lossy().into_owned()),
    );
    for (name, value) in command.get_envs() {
        if let Some(value) = value {
            config = config.env(name.to_string_lossy(), value.to_string_lossy());
        }
    }

    Ok(DynConnectTo::new(AcpAgent::new(config)))
}
