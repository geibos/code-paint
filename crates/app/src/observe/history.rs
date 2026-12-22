use super::{Archive, Recorder, epoch_ms};
use model::{
    Diagnostics, HttpStats, Node, PaintLanes, Performance, Phase, Queues, Snapshot, TransportStats,
};
use serde::Serialize;
use std::sync::Arc;
use tokio::sync::{Mutex, watch};

pub(super) const SECONDS: usize = 600;

#[derive(Serialize)]
struct Load {
    #[serde(rename = "id")]
    node_id: String,
    name: String,
    connected: bool,
    cpu_hps: f64,
    gpu_hps: f64,
    utilization: f64,
    reserve_ms: u32,
    inflight: u32,
    rtt_ms: f64,
}

impl From<&Node> for Load {
    fn from(node: &Node) -> Self {
        Self {
            node_id: node.id.clone(),
            name: node.name.clone(),
            connected: node.connected,
            cpu_hps: node.cpu_hps,
            gpu_hps: node.gpu_hps,
            utilization: node.utilization,
            reserve_ms: node.reserve_ms,
            inflight: node.inflight,
            rtt_ms: node.rtt_ms,
        }
    }
}

#[derive(Serialize)]
pub(super) struct Sample {
    at_ms: u64,
    generation: u64,
    phase: Phase,
    elapsed: f64,
    dry_run: bool,
    on_board: usize,
    total: usize,
    accepted: usize,
    accepted_ps: f64,
    pass_paints: Option<PaintLanes>,
    unpriced: PaintLanes,
    queued: usize,
    queues: Queues,
    synced: bool,
    sync_detail: String,
    deferred: usize,
    nodes: Vec<Load>,
    performance: Performance,
    http: HttpStats,
    transport: TransportStats,
    diagnostics: Diagnostics,
    lan_ms: [f64; 3],
    rtt_ms: [f64; 3],
}

impl Sample {
    #[expect(
        clippy::too_many_lines,
        reason = "Explicit allowlist for historical samples excludes image metadata and session logs"
    )]
    pub(super) fn capture(view: &Snapshot) -> Self {
        Self {
            at_ms: epoch_ms(),
            generation: view.generation,
            phase: view.phase,
            elapsed: view.elapsed,
            dry_run: view.dry_run,
            on_board: view.on_board,
            total: view.total,
            accepted: view.accepted,
            accepted_ps: view.accepted_ps,
            pass_paints: view.pass_paints,
            unpriced: view.unpriced,
            queued: view.queued,
            queues: view.queues,
            synced: view.synced,
            sync_detail: view.sync_detail.clone(),
            deferred: view.deferred,
            nodes: view.nodes.iter().map(Load::from).collect(),
            performance: view.performance.clone(),
            http: view.http.clone(),
            transport: view.transport.clone(),
            diagnostics: view.diagnostics,
            lan_ms: view.lan_ms,
            rtt_ms: view.rtt_ms,
        }
    }
}

pub(super) type Samples = Vec<Arc<Sample>>;

impl Archive {
    pub(super) fn new(screen: watch::Receiver<Snapshot>) -> Self {
        Self {
            screen,
            recorder: Arc::new(Recorder::default()),
            history: Mutex::default(),
        }
    }

    pub(super) async fn sample(&self) {
        let current = Sample::capture(&self.screen.borrow());
        self.add(current).await;
    }

    pub(super) async fn add(&self, sample: Sample) {
        let mut history = self.history.lock().await;
        if history.len() == SECONDS {
            let _old = history.pop_front();
        }
        history.push_back(Arc::new(sample));
    }

    pub(super) async fn recent(&self, limit: usize) -> Samples {
        let history = self.history.lock().await;
        let skip = history.len().saturating_sub(limit);
        history.iter().skip(skip).cloned().collect()
    }
}
