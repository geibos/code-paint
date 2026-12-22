//! Interactive Canvas coordinator and compute node.
mod cli;
mod control;
mod executor;
mod network;
mod observe;
mod paint;
mod power;
mod prepare;
mod runtime;
#[cfg(test)]
mod tests;

use anyhow::{Result, ensure};
use clap::Parser as _;
use cli::{Options, author};
use runtime::Runtime;
use std::io::{self, IsTerminal as _};
use tokio::sync::{mpsc, watch};
use tokio::task;

#[tokio::main]
async fn main() -> Result<()> {
    let options = Options::parse();
    if options.benchmark || options.bench_worker {
        return benchmark(&options).await;
    }
    if let Some(addr) = options.simulator {
        ensure!(addr.ip().is_loopback(), "Simulator requires loopback");
        return canvas::serve(addr).await;
    }
    ensure!(
        io::stdin().is_terminal() && io::stdout().is_terminal(),
        "Interactive mode needs a TTY. Use --benchmark for local measurements."
    );
    let interface = cli::select_interface(options.interface)?;
    let (_lock, store) = options.state()?;
    let local_node = options.node(&store)?;
    let app = Runtime::new(options, store, local_node, interface).await?;
    Box::pin(interact(app)).await
}

async fn benchmark(options: &Options) -> Result<()> {
    use std::io::Write as _;
    let guard = power::acquire().await;
    if let Err(reason) = &guard {
        writeln!(io::stderr(), "Idle sleep protection unavailable: {reason}")?;
    }
    if options.bench_worker {
        return executor::worker_bench::run(options).await;
    }
    compute::benchmark(options.threads, !options.no_gpu)
}

async fn interact(mut app: Runtime) -> Result<()> {
    let (snapshots, screen) = watch::channel(app.view.clone());
    let _observer = observe::start(&mut app, &screen).await?;
    let (actions, commands) = mpsc::channel(32);
    let terminal = task::spawn_blocking(move || tui::run(screen, actions));
    let outcome = app.run(commands, snapshots).await;
    drop(app);
    terminal.await??;
    outcome
}
