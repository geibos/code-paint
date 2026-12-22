//! Read-only coordinator telemetry. No operator action channel is held by the server.
mod history;
mod requests;
#[cfg(test)]
mod tests;

use crate::Runtime;
use anyhow::{Context as _, Result};
use axum::{
    Json, Router,
    extract::{Query, Request, State},
    http::{
        HeaderValue, StatusCode,
        header::{CACHE_CONTROL, HOST, ORIGIN},
        uri::Authority,
    },
    middleware::{self, Next},
    response::{IntoResponse as _, Response},
    routing::get,
};
use history::{SECONDS, Sample, Samples};
use hyper::server::conn::http1;
use hyper_util::{rt::TokioIo, service::TowerToHyperService};
use model::Snapshot;
use requests::Tail;
pub(crate) use requests::{Call, Recorder};
use serde::{Deserialize, Serialize};
use std::{
    collections::VecDeque,
    net::Ipv4Addr,
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Mutex, watch},
    task::JoinSet,
    time::{MissedTickBehavior, interval, sleep, timeout},
};

const CONNECTIONS: usize = 8;
type Timeline = VecDeque<Arc<Sample>>;

struct Archive {
    screen: watch::Receiver<Snapshot>,
    recorder: Arc<Recorder>,
    history: Mutex<Timeline>,
}

type Shared = Arc<Archive>;

fn epoch_ms() -> u64 {
    let now = SystemTime::UNIX_EPOCH.elapsed().unwrap_or_default();
    u64::try_from(now.as_millis()).unwrap_or(u64::MAX)
}

pub(crate) async fn start(
    app: &mut Runtime,
    screen: &watch::Receiver<Snapshot>,
) -> Result<JoinSet<()>> {
    let mut tasks = JoinSet::new();
    let port = app.options.observe_port;
    if !app.options.coordinator || port == 0 {
        return Ok(tasks);
    }
    let address = (Ipv4Addr::LOCALHOST, port);
    let listener = TcpListener::bind(address).await.with_context(|| {
        format!(
            "Cannot bind diagnostics on 127.0.0.1:{port}; choose another --observe-port or use 0"
        )
    })?;
    let state = Arc::new(Archive::new(screen.clone()));
    app.recorder = Some(Arc::clone(&state.recorder));
    app.event(format!(
        "Read-only diagnostics http://127.0.0.1:{port}/v1/snapshot"
    ));
    let _server = tasks.spawn(serve(listener, state));
    Ok(tasks)
}

async fn serve(listener: TcpListener, state: Shared) {
    let router = routes(Arc::clone(&state));
    let mut role = state.screen.clone();
    let mut connections = JoinSet::new();
    let mut tick = interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            () = async { drop(role.wait_for(|view| !view.coordinator).await); } => return,
            _ = tick.tick() => state.sample().await,
            _ = connections.join_next(), if !connections.is_empty() => {},
            client = listener.accept(), if connections.len() < CONNECTIONS => match client {
                Ok((socket, _)) => { let _task = connections.spawn(respond(socket, router.clone())); }
                Err(_) => sleep(Duration::from_millis(250)).await,
            }
        }
    }
}

async fn respond(socket: TcpStream, router: Router) {
    let service = TowerToHyperService::new(router);
    let connection = http1::Builder::new()
        .keep_alive(false)
        .serve_connection(TokioIo::new(socket), service);
    let _closed = timeout(Duration::from_secs(10), connection).await;
}

fn routes(state: Shared) -> Router {
    Router::new()
        .route("/v1/snapshot", get(snapshot))
        .route("/v1/metrics", get(metrics))
        .route("/v1/history", get(history))
        .route("/v1/logs", get(logs))
        .route("/v1/requests", get(requests))
        .layer(middleware::from_fn(local_only))
        .with_state(state)
}

// The forwarded local port may differ from the one listening on the server.
async fn local_only(request: Request, next: Next) -> Response {
    let headers = request.headers();
    let local = headers
        .get(HOST)
        .and_then(|host| host.to_str().ok())
        .filter(|host| !host.contains('@'))
        .and_then(|host| host.parse::<Authority>().ok())
        .is_some_and(|host| matches!(host.host(), "127.0.0.1" | "localhost" | "[::1]"));
    if !local || headers.contains_key(ORIGIN) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let mut response = next.run(request).await;
    let _old = response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn snapshot(State(state): State<Shared>) -> Json<Snapshot> {
    let mut view = state.screen.borrow().clone();
    if let Some(preview) = &mut view.preview {
        let path = &mut Arc::make_mut(preview).request.path;
        *path = path
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .into_owned()
            .into();
    }
    for node in &mut view.nodes {
        node.profile.fingerprint.clear();
    }
    Json(view)
}

async fn metrics(State(state): State<Shared>) -> Json<Sample> {
    Json(Sample::capture(&state.screen.borrow()))
}

#[derive(Serialize)]
struct Log {
    at_ms: u64,
    status: String,
    logs: Vec<String>,
    drops: Vec<String>,
}

async fn logs(State(state): State<Shared>) -> Json<Log> {
    let view = state.screen.borrow();
    Json(Log {
        at_ms: epoch_ms(),
        status: view.status.clone(),
        logs: view.logs.clone(),
        drops: view.drops.clone(),
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Range {
    limit: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Filter {
    limit: Option<usize>,
    #[serde(default)]
    problems: bool,
}

fn bounded(limit: Option<usize>, default: usize, maximum: usize) -> Result<usize, StatusCode> {
    let size = limit.unwrap_or(default);
    (1..=maximum)
        .contains(&size)
        .then_some(size)
        .ok_or(StatusCode::BAD_REQUEST)
}

async fn history(
    State(state): State<Shared>,
    Query(range): Query<Range>,
) -> Result<Json<Samples>, StatusCode> {
    let count = bounded(range.limit, 60, SECONDS)?;
    Ok(Json(state.recent(count).await))
}

async fn requests(
    State(state): State<Shared>,
    Query(filter): Query<Filter>,
) -> Result<Json<Tail>, StatusCode> {
    let count = bounded(filter.limit, 100, requests::CAPACITY)?;
    Ok(Json(state.recorder.tail(count, &filter).await))
}
