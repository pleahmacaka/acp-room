use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use agent_client_protocol::Error;
use agent_client_protocol::v1::schema::{
    CreateTerminalRequest, ReadTextFileRequest, TerminalExitStatus, TerminalId,
    TerminalOutputResponse, WriteTextFileRequest,
};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Command;
use tokio::sync::{oneshot, watch};

use crate::lock;

const DEFAULT_OUTPUT_LIMIT: usize = 1024 * 1024;

#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

#[derive(Clone)]
pub struct Local {
    root: Arc<PathBuf>,
    terminals: Arc<Mutex<HashMap<String, Terminal>>>,
    next: Arc<AtomicU64>,
}

#[derive(Clone)]
struct Terminal {
    output: Arc<Mutex<Output>>,
    exit: watch::Receiver<Option<TerminalExitStatus>>,
    kill: Arc<Mutex<Option<oneshot::Sender<()>>>>,
}

struct Output {
    bytes: Vec<u8>,
    limit: usize,
    truncated: bool,
}

impl Output {
    fn push(&mut self, chunk: &[u8]) {
        self.bytes.extend_from_slice(chunk);

        if self.bytes.len() > self.limit {
            let mut cut = self.bytes.len() - self.limit;
            while self.bytes.get(cut).is_some_and(|byte| byte & 0xC0 == 0x80) {
                cut += 1;
            }
            self.bytes.drain(..cut);
            self.truncated = true;
        }
    }
}

impl Local {
    pub fn new(root: &Path) -> anyhow::Result<Self> {
        Ok(Self {
            root: Arc::new(root.canonicalize()?),
            terminals: Arc::default(),
            next: Arc::default(),
        })
    }

    pub fn confine(&self, path: &Path) -> Result<PathBuf, Error> {
        let mut existing = path;
        let mut missing = Vec::new();

        while !existing.exists() {
            missing.push(existing.file_name().ok_or_else(outside)?);
            existing = existing.parent().ok_or_else(outside)?;
        }

        let real = existing
            .canonicalize()
            .map_err(Error::into_internal_error)?;
        if !real.starts_with(self.root.as_path()) {
            return Err(outside());
        }

        Ok(missing
            .iter()
            .rev()
            .fold(real, |path, name| path.join(name)))
    }

    pub async fn read(&self, request: &ReadTextFileRequest) -> Result<String, Error> {
        let path = self.confine(&request.path)?;
        let text = tokio::fs::read_to_string(path)
            .await
            .map_err(Error::into_internal_error)?;

        let skip = request
            .line
            .map_or(0, |line| line.saturating_sub(1) as usize);
        let take = request.limit.map_or(usize::MAX, |limit| limit as usize);

        Ok(text.split_inclusive('\n').skip(skip).take(take).collect())
    }

    pub async fn write(&self, request: &WriteTextFileRequest) -> Result<(), Error> {
        let path = self.confine(&request.path)?;
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(Error::into_internal_error)?;
        }

        tokio::fs::write(path, &request.content)
            .await
            .map_err(Error::into_internal_error)
    }

    pub fn create_terminal(&self, request: &CreateTerminalRequest) -> Result<TerminalId, Error> {
        let cwd = match &request.cwd {
            Some(cwd) => self.confine(cwd)?,
            None => self.root.as_ref().clone(),
        };

        let mut command = shell_command(&request.command, &request.args);
        command
            .current_dir(cwd)
            .envs(request.env.iter().map(|var| (&var.name, &var.value)))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(windows)]
        command.creation_flags(CREATE_NO_WINDOW);

        let mut child = command.spawn().map_err(Error::into_internal_error)?;
        let output = Arc::new(Mutex::new(Output {
            bytes: Vec::new(),
            limit: request
                .output_byte_limit
                .and_then(|limit| usize::try_from(limit).ok())
                .unwrap_or(DEFAULT_OUTPUT_LIMIT),
            truncated: false,
        }));

        let readers = [
            child
                .stdout
                .take()
                .map(|pipe| tokio::spawn(collect(pipe, output.clone()))),
            child
                .stderr
                .take()
                .map(|pipe| tokio::spawn(collect(pipe, output.clone()))),
        ];
        let (exit_tx, exit_rx) = watch::channel(None);
        let (kill_tx, kill_rx) = oneshot::channel();

        tokio::spawn(async move {
            let status = tokio::select! {
                status = child.wait() => status,
                _ = kill_rx => {
                    let _ = child.kill().await;
                    child.wait().await
                }
            };
            for reader in readers.into_iter().flatten() {
                let _ = reader.await;
            }
            let _ = exit_tx.send(Some(exit_status(status.ok())));
        });

        let id = format!("term-{}", self.next.fetch_add(1, Ordering::Relaxed));
        lock(&self.terminals).insert(
            id.clone(),
            Terminal {
                output,
                exit: exit_rx,
                kill: Arc::new(Mutex::new(Some(kill_tx))),
            },
        );

        Ok(TerminalId::new(id))
    }

    pub fn output(&self, id: &TerminalId) -> Result<TerminalOutputResponse, Error> {
        let terminal = self.terminal(id)?;
        let (text, truncated) = {
            let output = lock(&terminal.output);
            (
                String::from_utf8_lossy(&output.bytes).into_owned(),
                output.truncated,
            )
        };
        let exit = terminal.exit.borrow().clone();

        Ok(TerminalOutputResponse::new(text, truncated).exit_status(exit))
    }

    pub async fn wait(&self, id: &TerminalId) -> Result<TerminalExitStatus, Error> {
        let mut exit = self.terminal(id)?.exit;
        let status = exit
            .wait_for(Option::is_some)
            .await
            .map_err(Error::into_internal_error)?;

        Ok(status.clone().unwrap_or_default())
    }

    pub fn kill(&self, id: &TerminalId) -> Result<(), Error> {
        let kill = lock(&self.terminal(id)?.kill).take();
        if let Some(kill) = kill {
            let _ = kill.send(());
        }

        Ok(())
    }

    pub fn release(&self, id: &TerminalId) -> Result<(), Error> {
        self.kill(id)?;
        lock(&self.terminals).remove(id.0.as_ref());

        Ok(())
    }

    fn terminal(&self, id: &TerminalId) -> Result<Terminal, Error> {
        lock(&self.terminals)
            .get(id.0.as_ref())
            .cloned()
            .ok_or_else(|| Error::invalid_params().data(format!("unknown terminal {}", id.0)))
    }
}

fn shell_command(command: &str, args: &[String]) -> Command {
    if !args.is_empty() {
        let mut direct = Command::new(command);
        direct.args(args);
        return direct;
    }

    if cfg!(windows) {
        let mut shell = Command::new("cmd");
        shell.args(["/C", command]);
        shell
    } else {
        let mut shell = Command::new("sh");
        shell.args(["-c", command]);
        shell
    }
}

async fn collect(mut pipe: impl AsyncRead + Unpin, output: Arc<Mutex<Output>>) {
    let mut buffer = [0; 8192];

    while let Ok(read) = pipe.read(&mut buffer).await {
        if read == 0 {
            break;
        }

        lock(&output).push(&buffer[..read]);
    }
}

fn exit_status(status: Option<ExitStatus>) -> TerminalExitStatus {
    let code = status
        .and_then(|status| status.code())
        .map(i32::cast_unsigned);

    TerminalExitStatus::new()
        .exit_code(code)
        .signal(status.and_then(signal_name))
}

#[cfg(unix)]
fn signal_name(status: ExitStatus) -> Option<String> {
    use std::os::unix::process::ExitStatusExt;

    status.signal().map(|signal| signal.to_string())
}

#[cfg(not(unix))]
const fn signal_name(_: ExitStatus) -> Option<String> {
    None
}

fn outside() -> Error {
    Error::invalid_params().data("path is outside the attach directory")
}
