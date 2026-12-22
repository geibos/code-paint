use crate::{
    Attempt, Reply,
    simulation::{BITS, END, Event, KIB, SIDE, Simulation},
    valid_name,
};
use anyhow::{Result, ensure};
use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::{
        DefaultBodyLimit, Query, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::{StatusCode, header::RETRY_AFTER},
    response::{IntoResponse as _, Response},
    routing::{get, post},
};
use core::{mem, net::SocketAddr, time::Duration};
use futures_util::stream;
use hex::FromHex;
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::conn::auto::Builder,
    service::TowerToHyperService,
};
use model::Pixel;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{io, sync::Arc};
use tokio::{
    net::TcpListener,
    sync::{Mutex, Semaphore, broadcast},
    task::JoinSet,
    time::{interval, sleep, timeout},
};
use tower_http::compression::CompressionLayer;

/// Serve a loopback-only development Canvas.
///
/// `POST /sim` controls the next paint via
/// `status` (400/403/409/429/5xx) or `drop_after_accept`. Persistent settings include
/// `read_only`, `delay_ms` for writes, `board_delay_ms` for snapshots and
/// `pricing_delay_ms` for challenges (0–30000 ms).
/// Use `expire`, `reload`, `disconnect` (true) or `pixel` (x, y, rgb)
/// to change state immediately. Drop the future to stop serving.
///
/// # Errors
/// Returns an error for non-loopback addresses or a failed bind/accept.
pub async fn serve(addr: SocketAddr) -> Result<()> {
    ensure!(
        addr.ip().is_loopback(),
        "Canvas simulator must bind to loopback"
    );
    // The two HTTP windows share one origin. Keep room for idle sockets and /sim.
    let sockets = super::request_ceiling()
        .saturating_mul(2)
        .saturating_add(32);
    run(TcpListener::bind(addr).await?, sockets).await
}

async fn board(State(server): State<Shared>) -> Vec<u8> {
    let delay = server.faults.lock().await.board_delay;
    let snapshot = server.board.rgb().await;
    if !delay.is_zero() {
        sleep(delay).await;
    }
    snapshot
}

async fn heat(State(server): State<Shared>) -> Result<Vec<u8>, StatusCode> {
    server.board.heat().await.ok_or(StatusCode::NOT_FOUND)
}

fn routes() -> Router {
    Router::new()
        .route("/api/config", get(config))
        .route("/api/board", get(board))
        .route("/api/heat", get(heat))
        .route("/api/challenge", get(challenge))
        .route("/api/paint", post(paint))
        .route("/api/ws", get(upgrade))
        .route("/sim", post(control))
        .layer(DefaultBodyLimit::max(4096))
        .layer(CompressionLayer::new())
        .with_state(Arc::new(Server {
            board: Simulation::new(),
            faults: Mutex::default(),
            sockets: Arc::new(Semaphore::new(16)),
        }))
}

pub(super) async fn run(listener: TcpListener, max_connections: usize) -> Result<()> {
    let app = routes();
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            _ = connections.join_next(), if !connections.is_empty() => {},
            accepted = listener.accept(), if connections.len() < max_connections => {
                let (tcp, _) = accepted?;
                let service = TowerToHyperService::new(app.clone());
                let _connection = connections.spawn(async move {
                    let mut builder = Builder::new(TokioExecutor::new());
                    let _limits = builder.http2().max_concurrent_streams(128);
                    let connection = builder.serve_connection_with_upgrades(TokioIo::new(tcp), service);
                    // Bound idle clients as well as partially uploaded requests.
                    let _ = timeout(Duration::from_secs(90), connection).await;
                });
            }
        }
    }
}

type Shared = Arc<Server>;
struct Server {
    board: Simulation,
    faults: Mutex<Faults>,
    sockets: Arc<Semaphore>,
}

#[derive(Default)]
struct Faults {
    status: Option<StatusCode>,
    drop_after_accept: bool,
    delay: Duration,
    pricing_delay: Duration,
    board_delay: Duration,
    read_only: bool,
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct Command {
    status: Option<u16>,
    delay_ms: Option<u64>,
    pricing_delay_ms: Option<u64>,
    board_delay_ms: Option<u64>,
    read_only: Option<bool>,
    drop_after_accept: Option<bool>,
    expire: bool,
    reload: bool,
    disconnect: bool,
    pixel: Option<Pixel>,
}

impl Command {
    fn valid(&self) -> bool {
        self.delay_ms.is_none_or(|millis| millis <= 30_000)
            && self.pricing_delay_ms.is_none_or(|millis| millis <= 30_000)
            && self.board_delay_ms.is_none_or(|millis| millis <= 30_000)
            && self
                .status
                .is_none_or(|code| matches!(code, 400 | 403 | 409 | 429 | 500..=599))
    }

    fn notify(&self, simulation: &Simulation) {
        if self.reload {
            simulation.notify(Event::Reload);
        }
        if self.disconnect {
            simulation.notify(Event::Disconnect);
        }
    }

    fn configure(&self, faults: &mut Faults) {
        if let Some(code) = self.status {
            faults.status = StatusCode::from_u16(code).ok();
        }
        if let Some(closed) = self.read_only {
            faults.read_only = closed;
        }
        if let Some(disconnect) = self.drop_after_accept {
            faults.drop_after_accept = disconnect;
        }
        if let Some(millis) = self.delay_ms {
            faults.delay = Duration::from_millis(millis);
        }
        if let Some(millis) = self.pricing_delay_ms {
            faults.pricing_delay = Duration::from_millis(millis);
        }
        if let Some(millis) = self.board_delay_ms {
            faults.board_delay = Duration::from_millis(millis);
        }
    }
}

async fn control(State(server): State<Shared>, Json(command): Json<Command>) -> StatusCode {
    if !command.valid() {
        return StatusCode::BAD_REQUEST;
    }
    let simulation = &server.board;
    if let Some(pixel) = command.pixel
        && simulation.overwrite(pixel).await.is_err()
    {
        return StatusCode::BAD_REQUEST;
    }
    if command.expire {
        simulation.expire().await;
    }
    command.notify(simulation);
    command.configure(&mut *server.faults.lock().await);
    StatusCode::NO_CONTENT
}

async fn config(State(server): State<Shared>) -> Json<Value> {
    let closed = server.faults.lock().await.read_only;
    Json(
        json!({"width":SIDE,"height":SIDE,"pow":"argon2id","base_bits":BITS,"pow_kib":KIB,"ends_at":END,"read_only":closed,"epoch_s":60,"max_extra_bits":4,"repaint_bits":1}),
    )
}

#[derive(Deserialize)]
struct Coordinate {
    #[serde(rename = "x")]
    column: u16,
    #[serde(rename = "y")]
    row: u16,
}
async fn challenge(
    State(server): State<Shared>,
    Query(coords): Query<Coordinate>,
) -> Result<Json<Value>, StatusCode> {
    let delay = server.faults.lock().await.pricing_delay;
    if !delay.is_zero() {
        sleep(delay).await;
    }
    let pixel = Pixel {
        x: coords.column,
        y: coords.row,
        rgb: [0; 3],
    };
    let price = server
        .board
        .challenge(pixel)
        .await
        .map_err(|_outside_board| StatusCode::BAD_REQUEST)?;
    Ok(Json(
        json!({"bits":price.bits,"kib":price.kib,"epoch":hex::encode(price.epoch)}),
    ))
}

#[derive(Deserialize)]
struct Paint {
    #[serde(rename = "x")]
    column: u16,
    #[serde(rename = "y")]
    row: u16,
    color: String,
    epoch: String,
    nonce: u64,
    #[serde(default)]
    name: String,
}

impl Paint {
    fn pixel(&self) -> Result<Pixel, &'static str> {
        let rgb = FromHex::from_hex(&self.color).map_err(|_bad_color| "Invalid color")?;
        Ok(Pixel {
            x: self.column,
            y: self.row,
            rgb,
        })
    }

    async fn attempt(&self, simulation: &Simulation) -> Result<Attempt<'_>, &'static str> {
        if !valid_name(&self.name) {
            return Err("Invalid name");
        }
        let pixel = self.pixel()?;
        let epoch = FromHex::from_hex(&self.epoch).map_err(|_bad_epoch| "Invalid epoch")?;
        let mut challenge = simulation
            .challenge(pixel)
            .await
            .map_err(|_bounds| "Pixel outside board")?;
        challenge.epoch = epoch;
        Ok(Attempt {
            pixel,
            challenge,
            nonce: self.nonce,
            name: &self.name,
        })
    }
}

async fn paint(State(server): State<Shared>, body: Bytes) -> Response {
    let Ok(request) = serde_json::from_slice::<Paint>(&body) else {
        return invalid("Invalid JSON");
    };
    if let Some(failure) = reject(&server).await {
        return failure;
    }
    let attempt = match request.attempt(&server.board).await {
        Ok(attempt) => attempt,
        Err(reason) => return invalid(reason),
    };
    match server.board.paint(attempt).await {
        Ok(Reply::Accepted) => acknowledge(&server).await,
        Ok(Reply::Invalid(reason)) => invalid(&reason),
        Ok(Reply::Conflict(_)) => conflict(attempt.challenge.bits),
        Ok(Reply::Closed(_) | Reply::Limited(_) | Reply::Server(_)) | Err(_) => {
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

async fn reject(server: &Server) -> Option<Response> {
    let delay = server.faults.lock().await.delay;
    if !delay.is_zero() {
        sleep(delay).await;
    }
    let mut faults = server.faults.lock().await;
    if faults.read_only {
        return Some((StatusCode::FORBIDDEN, "Canvas is closed").into_response());
    }
    let status = faults.status.take()?;
    drop(faults);
    Some(match status {
        StatusCode::BAD_REQUEST => invalid("Simulated rejection"),
        StatusCode::TOO_MANY_REQUESTS => (status, [(RETRY_AFTER, "60")]).into_response(),
        _ => status.into_response(),
    })
}

async fn acknowledge(server: &Server) -> Response {
    if mem::take(&mut server.faults.lock().await.drop_after_accept) {
        // Abort the actual HTTP response *after* committing, not a 5xx imitation.
        let aborted = stream::once(async {
            Err::<Bytes, _>(io::Error::from(io::ErrorKind::ConnectionAborted))
        });
        Body::from_stream(aborted).into_response()
    } else {
        StatusCode::OK.into_response()
    }
}

fn conflict(bits: u8) -> Response {
    (StatusCode::CONFLICT, Json(json!({"bits":bits}))).into_response()
}

fn invalid(reason: &str) -> Response {
    (StatusCode::BAD_REQUEST, Json(json!({"error":reason}))).into_response()
}

async fn upgrade(State(server): State<Shared>, request: WebSocketUpgrade) -> Response {
    let Ok(permit) = Arc::clone(&server.sockets).try_acquire_owned() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let events = server.board.subscribe();
    request
        .max_frame_size(4096)
        .max_message_size(4096)
        .on_upgrade(async move |socket| {
            stream_changes(socket, events).await;
            drop(permit);
        })
}

fn format_change(event: Event) -> Option<String> {
    match event {
        Event::Reload => Some("reload".into()),
        Event::Pixel(pixel, name) => Some(format!(
            "{},{},{},{}",
            pixel.x,
            pixel.y,
            hex::encode(pixel.rgb),
            name
        )),
        Event::Disconnect => None,
    }
}

async fn stream_changes(mut socket: WebSocket, mut events: broadcast::Receiver<Event>) {
    let mut ping = interval(Duration::from_secs(10));
    ping.reset();
    loop {
        let Some(line) = tokio::select!(
            _ = ping.tick() => Some("ping".into()),
            received = socket.recv() => match received {
                Some(Ok(Message::Pong(_) | Message::Ping(_) | Message::Text(_))) => continue,
                _ => return,
            },
            event = events.recv() => event.ok().and_then(format_change),
        ) else {
            return;
        };
        let sending = socket.send(Message::Text(line.into()));
        if !matches!(timeout(Duration::from_secs(5), sending).await, Ok(Ok(()))) {
            return;
        }
    }
}
