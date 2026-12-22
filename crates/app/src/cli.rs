use anyhow::{Context as _, Result, ensure};
use clap::Parser;
use directories::ProjectDirs;
use model::{HttpMode, Node};
use std::{
    fs::{self, File},
    io::{self, IsTerminal as _, Write as _},
    net::{Ipv4Addr, SocketAddr},
    path::PathBuf,
    sync::LazyLock,
};
use storage::Store;

static VERSION: LazyLock<String> =
    LazyLock::new(|| format!("{} (LAN v{})", env!("CARGO_PKG_VERSION"), cluster::VERSION));

#[derive(Parser)]
#[command(version = VERSION.as_str(), about = "Canvas LAN painter. Only run on a trusted network.")]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent CLI switches; incompatible modes are constrained by clap"
)]
pub(crate) struct Options {
    /// Select images and coordinate nodes in this terminal.
    #[arg(long)]
    pub coordinator: bool,
    /// Coordinate an isolated, synthetic board. No external Canvas HTTP traffic.
    #[arg(long,conflicts_with_all=["yes","local","simulator"])]
    pub dry_run: bool,
    /// Skip the final prompt for the first explicit live start only.
    #[arg(long, requires = "coordinator")]
    pub yes: bool,
    /// Artist name for live publication.
    #[arg(long,value_parser=author)]
    pub name: Option<String>,
    /// Display name on the local network.
    #[arg(long)]
    pub node_name: Option<String>,
    /// Select a local IPv4 address for discovery.
    #[arg(long)]
    pub interface: Option<Ipv4Addr>,
    /// Use a separate local state directory.
    #[arg(long, env = "CODE_PAINT_STATE")]
    pub state_dir: Option<PathBuf>,
    /// Run the local CPU/GPU benchmark and exit.
    #[arg(long,conflicts_with_all=["coordinator","simulator","dry_run"])]
    pub benchmark: bool,
    /// Measure the local worker queue with synthetic batches, without LAN or Canvas.
    #[arg(long, conflicts_with_all = ["benchmark", "coordinator", "simulator", "dry_run"])]
    pub bench_worker: bool,
    /// Disable GPU probing and use CPU only.
    #[arg(long)]
    pub no_gpu: bool,
    /// Limit the number of CPU threads (1-256).
    #[arg(long,value_parser=threads)]
    pub threads: Option<usize>,
    /// Run the development simulator on a loopback address instead of opening the TUI.
    #[arg(long,conflicts_with_all=["local","coordinator"])]
    pub simulator: Option<SocketAddr>,
    /// Test against an explicit loopback Canvas simulator.
    #[arg(long, requires = "coordinator")]
    pub local: Option<String>,
    /// Canvas REST protocol. Does not change WebSocket or LAN traffic.
    #[arg(long, value_name = "auto|1.1|2", default_value = "auto", value_parser = http_mode, requires = "coordinator", conflicts_with_all = ["dry_run", "benchmark", "bench_worker"])]
    pub http_version: HttpMode,
    /// Read-only diagnostics on 127.0.0.1 for the coordinator. Zero disables the listener.
    #[arg(long, default_value_t = 9867, requires = "coordinator", conflicts_with_all = ["benchmark", "bench_worker"])]
    pub observe_port: u16,
}

fn http_mode(input: &str) -> Result<HttpMode, String> {
    match input {
        "auto" => Ok(HttpMode::Auto),
        "1.1" => Ok(HttpMode::Http1),
        "2" => Ok(HttpMode::Http2),
        _ => Err("Expected auto, 1.1 or 2".into()),
    }
}

pub(crate) fn author(input: &str) -> Result<String, String> {
    let name = input.trim();
    if !(1..=16).contains(&name.len())
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b" _.-".contains(&byte))
    {
        return Err("Name: 1-16 letters, digits, spaces, _ . -".to_owned());
    }
    Ok(name.to_owned())
}

fn threads(input: &str) -> Result<usize, String> {
    input
        .parse::<usize>()
        .ok()
        .filter(|count| (1..=256).contains(count))
        .ok_or_else(|| "Use 1 to 256 CPU threads".to_owned())
}

type LockedStore = (File, Store);

impl Options {
    pub(crate) fn state(&self) -> Result<LockedStore> {
        let dir = self
            .state_dir
            .clone()
            .or_else(|| {
                ProjectDirs::from("", "", "code-paint").map(|dirs| dirs.data_local_dir().to_owned())
            })
            .context("Set --state-dir to a writable directory")?;
        fs::create_dir_all(&dir)?;
        let lock = File::options()
            .create(true)
            .write(true)
            .truncate(false)
            .open(dir.join("session.lock"))?;
        lock.try_lock()
            .context("Another code-paint process uses this state directory")?;
        Ok((lock, Store::open(&dir.join("state.sqlite3"))?))
    }
    pub(crate) fn node(&self, store: &Store) -> Result<Node> {
        let name = match &self.node_name {
            Some(chosen) => chosen.clone(),
            None => hostname::get()?.to_string_lossy().into_owned(),
        };
        ensure!(
            !name.trim().is_empty() && name.len() <= 63 && !name.contains(char::is_control),
            "Invalid node name"
        );
        Ok(Node {
            id: store.node_id()?,
            name,
            connected: true,
            ..Node::default()
        })
    }
}

pub(crate) fn select_interface(requested: Option<Ipv4Addr>) -> Result<Ipv4Addr> {
    let choices = cluster::interfaces()?;
    if let Some(addr) = requested {
        ensure!(
            addr.is_loopback() || choices.contains(&addr),
            "Not a local interface: {addr}"
        );
        return Ok(addr);
    }
    match choices.as_slice() {
        [] => Ok(Ipv4Addr::LOCALHOST),
        [only] => Ok(*only),
        _ => choose(&choices),
    }
}

fn choose(choices: &[Ipv4Addr]) -> Result<Ipv4Addr> {
    ensure!(
        io::stdin().is_terminal(),
        "Select a LAN with --interface IP"
    );
    let mut output = io::stdout().lock();
    writeln!(
        output,
        "Select the trusted LAN for this session (or use --interface IP):"
    )?;
    for (index, addr) in (1..).zip(choices) {
        writeln!(output, "  {index}. {addr}")?;
    }
    write!(output, "Interface number: ")?;
    output.flush()?;
    read_interface(choices)
}

fn read_interface(choices: &[Ipv4Addr]) -> Result<Ipv4Addr> {
    let mut line = String::new();
    let _length = io::stdin().read_line(&mut line)?;
    let selected = line
        .trim()
        .parse::<usize>()?
        .checked_sub(1)
        .context("Invalid selection")?;
    choices
        .get(selected)
        .copied()
        .context("Invalid interface number")
}
