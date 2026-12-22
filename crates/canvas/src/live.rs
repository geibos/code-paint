use self::InvalidResponse::Decode;
use crate::{Attempt, Config, Conflict, Refresh, Reply, Source, Update, validate_work};
use anyhow::{Context as _, Result, bail, ensure};
use core::{fmt, net::SocketAddr, time::Duration};
use futures_util::{SinkExt as _, StreamExt as _};
use hex::FromHex;
use model::{Board, Challenge, HttpMode, Pixel, TransportStats};
use reqwest::{
    Client, ClientBuilder, Response, StatusCode, Version,
    header::{HeaderMap, RETRY_AFTER},
    redirect, retry,
};
use rustls::{AlertDescription, Error as TlsError};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io::ErrorKind::{
    AddrNotAvailable, BrokenPipe, ConnectionAborted, ConnectionRefused, ConnectionReset,
    HostUnreachable, NetworkDown, NetworkUnreachable, NotConnected, OutOfMemory, TimedOut,
    UnexpectedEof,
};
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU8, Ordering},
    },
    time::SystemTime,
};
use tokio::{
    sync::{Notify, mpsc},
    time::timeout,
};
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{Error as SocketError, Message, protocol::WebSocketConfig},
};

const MAX_JSON: usize = 16 * 1024;
const MAX_PIXELS: usize = 16 * 1024 * 1024;
const CONNECT: Duration = Duration::from_secs(8);
const IDLE: Duration = Duration::from_secs(60);

#[derive(Debug)]
enum HttpFailure {
    Throttled(Duration),
    Forbidden(&'static str),
    Get(StatusCode, String),
    Paint(StatusCode),
}

impl fmt::Display for HttpFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Throttled(wait) => {
                write!(f, "Canvas HTTP 429: retry after {} s", wait.as_secs_f64())
            }
            Self::Forbidden(reason) => write!(f, "Canvas HTTP 403: {reason}"),
            Self::Get(status, path) => write!(f, "Canvas {path}: {status}"),
            Self::Paint(status) => write!(f, "Unexpected Canvas paint status: {status}"),
        }
    }
}

/// Recover a failed GET or unexpected POST status through added error context.
/// Transport and decoding failures have no status.
#[must_use]
pub fn http_status(error: &anyhow::Error) -> Option<u16> {
    Some(match error.downcast_ref::<HttpFailure>()? {
        HttpFailure::Throttled(_) => 429,
        HttpFailure::Forbidden(_) => 403,
        HttpFailure::Get(status, _) | HttpFailure::Paint(status) => status.as_u16(),
    })
}

/// True only for an HTTP/2 `GOAWAY` with `NO_ERROR`, not a reset or cancellation.
/// This says nothing about whether a paint was committed.
#[must_use]
pub fn orderly_shutdown(error: &anyhow::Error) -> bool {
    error
        .chain()
        .find_map(|cause| cause.downcast_ref::<h2::Error>())
        .is_some_and(|stream| stream.is_go_away() && stream.reason() == Some(h2::Reason::NO_ERROR))
}

#[derive(Debug)]
enum InvalidResponse {
    Decode(&'static str),
    Protocol,
}

impl fmt::Display for InvalidResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Decode(message) => message,
            Self::Protocol => "Canvas response did not use the required HTTP version",
        })
    }
}

/// Fixed diagnostic category for a failed call, independent of its retry policy.
/// No error text, URLs or response bodies are returned.
#[must_use]
pub fn failure_kind(error: &anyhow::Error) -> &'static str {
    if orderly_shutdown(error) {
        return "goaway";
    }
    if let Some(stream) = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<h2::Error>())
    {
        return transport_failure(error).unwrap_or_else(|| frame_kind(stream));
    }
    match error.downcast_ref::<InvalidResponse>() {
        Some(InvalidResponse::Protocol) => "protocol negotiation",
        Some(Decode(_)) => "decode",
        None if error.is::<serde_json::Error>() => "decode",
        None => transport_failure(error).unwrap_or("other"),
    }
}

fn frame_kind(stream: &h2::Error) -> &'static str {
    if stream.is_go_away() {
        "h2 goaway"
    } else if stream.is_reset() {
        "h2 reset"
    } else {
        "h2"
    }
}

/// Classify a transient Canvas transport failure without exposing request or error text.
/// A failed POST may already have committed; this is not permission to replay it.
#[must_use]
pub fn transport_failure(error: &anyhow::Error) -> Option<&'static str> {
    if http_status(error).is_some() {
        return None;
    }
    if protocol_refused(error) {
        return Some("protocol negotiation");
    }
    classify_transport(error)
}

fn protocol_refused(error: &anyhow::Error) -> bool {
    error.chain().any(|mut cause| {
        // io::Error::source skips the wrapped error itself, including TLS alerts.
        while let Some(inner) = cause
            .downcast_ref::<io::Error>()
            .and_then(io::Error::get_ref)
        {
            cause = inner;
        }
        matches!(
            cause.downcast_ref::<TlsError>(),
            Some(TlsError::AlertReceived(
                AlertDescription::NoApplicationProtocol
            ))
        ) || cause
            .downcast_ref::<h2::Error>()
            .is_some_and(|stream| stream.reason() == Some(h2::Reason::HTTP_1_1_REQUIRED))
    })
}

fn classify_transport(error: &anyhow::Error) -> Option<&'static str> {
    let mut category = None;
    for cause in error.chain() {
        if cause.is::<serde_json::Error>() {
            return None;
        }
        if let Some(request) = cause.downcast_ref::<reqwest::Error>() {
            category = request_failure(request);
        }
        if let Some(protocol) = cause.downcast_ref::<hyper::Error>() {
            category = protocol_failure(protocol).or(category);
        }
        if let Some(stream) = cause.downcast_ref::<h2::Error>() {
            return stream_failure(stream);
        }
        if let Some(socket) = cause.downcast_ref::<io::Error>() {
            return socket_failure(socket);
        }
    }
    category
}

fn request_failure(request: &reqwest::Error) -> Option<&'static str> {
    if request.is_timeout() {
        Some("timeout")
    } else if request.is_connect() {
        Some("connect")
    } else if request.is_body() || request.is_decode() {
        Some("read")
    } else {
        None
    }
}

fn protocol_failure(protocol: &hyper::Error) -> Option<&'static str> {
    if protocol.is_timeout() {
        Some("timeout")
    } else if protocol.is_incomplete_message() || protocol.is_closed() || protocol.is_canceled() {
        Some("read")
    } else {
        None
    }
}

fn stream_failure(stream: &h2::Error) -> Option<&'static str> {
    if let Some(socket) = stream.get_io() {
        return socket_failure(socket).or(Some("read"));
    }
    // Keep protocol errors and peer overload on the normal backoff path.
    match stream.reason()? {
        h2::Reason::REFUSED_STREAM => Some("h2 refused"),
        h2::Reason::CANCEL | h2::Reason::NO_ERROR | h2::Reason::INTERNAL_ERROR => {
            if stream.is_go_away() {
                Some("h2 goaway")
            } else {
                Some("h2 reset")
            }
        }
        _ => None,
    }
}

fn socket_failure(error: &io::Error) -> Option<&'static str> {
    #[cfg(unix)]
    if resource_exhausted(error) {
        return Some("resource");
    }
    socket_kind(error.kind())
}

fn socket_kind(kind: io::ErrorKind) -> Option<&'static str> {
    if matches!(kind, AddrNotAvailable | OutOfMemory) {
        Some("resource")
    } else if kind == TimedOut {
        Some("timeout")
    } else if matches!(
        kind,
        ConnectionRefused | HostUnreachable | NetworkUnreachable | NetworkDown
    ) {
        Some("connect")
    } else if matches!(
        kind,
        ConnectionReset | ConnectionAborted | NotConnected | BrokenPipe
    ) {
        Some("reset")
    } else {
        (kind == UnexpectedEof).then_some("read")
    }
}

#[cfg(unix)]
fn resource_exhausted(error: &io::Error) -> bool {
    use rustix::io::Errno;
    matches!(
        Errno::from_io_error(error),
        Some(Errno::MFILE | Errno::NFILE | Errno::NOBUFS)
    )
}

/// Return whether this Canvas GET failed permanently with a server prohibition.
#[must_use]
pub fn forbidden(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<HttpFailure>(),
        Some(HttpFailure::Forbidden(_))
    )
}

/// Retrieve the server's wait interval from a rate-limited Canvas GET, even with added context.
#[must_use]
pub fn retry_after(error: &anyhow::Error) -> Option<Duration> {
    if let Some(HttpFailure::Throttled(wait)) = error.downcast_ref::<HttpFailure>() {
        Some(*wait)
    } else {
        None
    }
}

// Each lane is an independent gauge. No other data is published with a version.
#[derive(Default)]
struct Protocol(AtomicU8);

impl Protocol {
    fn record(&self, version: Version) {
        let code = match version {
            Version::HTTP_11 => 1,
            Version::HTTP_2 => 2,
            _ => 3,
        };
        self.0.store(code, Ordering::Relaxed);
    }

    fn publish(&self, slot: &mut Option<HttpMode>) {
        // A fresh connection has not observed this lane yet. A previous
        // response from the same pass is still the last known response.
        *slot = match self.0.load(Ordering::Relaxed) {
            0 => return,
            1 => Some(HttpMode::Http1),
            2 => Some(HttpMode::Http2),
            _ => None,
        };
    }
}

#[derive(Default)]
struct Protocols {
    config: Protocol,
    board: Protocol,
    pricing: Protocol,
    publish: Protocol,
}

// A missing TCP segment stalls every HTTP/2 stream on that socket.
struct WorkPools {
    prices: Client,
    paints: Client,
    fallback: Option<Client>,
    refused: AtomicBool,
}

impl WorkPools {
    fn new(mode: HttpMode, builder: &impl Fn() -> ClientBuilder) -> reqwest::Result<Option<Self>> {
        let fallback = match mode {
            HttpMode::Http1 => return Ok(None),
            HttpMode::Http2 => None,
            HttpMode::Auto => Some(Remote::pool(builder(), HttpMode::Http1)?),
        };
        Ok(Some(Self {
            prices: Remote::pool(builder(), HttpMode::Http2)?,
            paints: Remote::pool(builder(), HttpMode::Http2)?,
            fallback,
            refused: AtomicBool::new(false),
        }))
    }
}

pub(super) struct Remote {
    http: Client,
    layers: Client,
    multiplexed: Option<WorkPools>,
    mode: HttpMode,
    negotiated_h2: AtomicBool,
    protocols: Protocols,
    api: String,
    websocket: String,
    stop_diagnostics: Notify,
}

#[derive(Deserialize)]
struct Settings {
    width: u32,
    height: u32,
    pow: Option<String>,
    #[serde(flatten)]
    config: Config,
}

#[derive(Deserialize)]
struct Price {
    bits: u8,
    kib: u32,
    epoch: String,
}

#[derive(Serialize)]
struct Submission<'request> {
    #[serde(rename = "x")]
    column: u16,
    #[serde(rename = "y")]
    row: u16,
    color: String,
    epoch: String,
    nonce: u64,
    #[serde(skip_serializing_if = "str::is_empty")]
    name: &'request str,
}

impl<'author> From<Attempt<'author>> for Submission<'author> {
    fn from(attempt: Attempt<'author>) -> Self {
        Self {
            column: attempt.pixel.x,
            row: attempt.pixel.y,
            color: hex::encode(attempt.pixel.rgb),
            epoch: hex::encode(attempt.challenge.epoch),
            nonce: attempt.nonce,
            name: attempt.name,
        }
    }
}

impl Remote {
    pub(super) fn live(mode: HttpMode) -> Result<Self> {
        Self::new(
            "https://canvas.bandwidthyt.com/api".into(),
            "wss://canvas.bandwidthyt.com/api/ws".into(),
            mode,
            Client::builder,
        )
    }

    fn loopback(base: &str) -> Result<SocketAddr> {
        // Rebuild both origins from a numeric address; never resolve even localhost via DNS.
        let authority = base
            .strip_prefix("http://")
            .context("Expected http://loopback:port")?
            .trim_end_matches('/');
        let addr: SocketAddr = if let Some(port) = authority.strip_prefix("localhost:") {
            ([127, 0, 0, 1], port.parse::<u16>()?).into()
        } else {
            authority
                .parse()
                .context("Expected a loopback socket address")?
        };
        ensure!(
            addr.ip().is_loopback() && addr.port() != 0,
            "Simulator must be on loopback"
        );
        Ok(addr)
    }

    pub(super) fn local(base: &str, mode: HttpMode) -> Result<Self> {
        let addr = Self::loopback(base)?;
        Self::new(
            format!("http://{addr}/api"),
            format!("ws://{addr}/api/ws"),
            mode,
            Self::simulator_pool,
        )
    }

    fn simulator_pool() -> ClientBuilder {
        // Reuse sockets between bursts instead of consuming an ephemeral port
        // per request. Release idle connections promptly for simulator control.
        Client::builder()
            .pool_max_idle_per_host(super::request_ceiling().saturating_mul(2))
            .pool_idle_timeout(Duration::from_secs(1))
    }

    fn new(
        api: String,
        websocket: String,
        mode: HttpMode,
        builder: impl Fn() -> ClientBuilder,
    ) -> Result<Self> {
        // Cleartext has no ALPN. Only explicit HTTP/2 opts into prior knowledge.
        let policy = if mode == HttpMode::Auto && api.starts_with("http://") {
            HttpMode::Http1
        } else {
            mode
        };
        Ok(Self {
            http: Self::pool(builder(), policy)?,
            layers: Self::pool(builder(), policy)?,
            multiplexed: WorkPools::new(policy, &builder)?,
            mode,
            negotiated_h2: AtomicBool::new(false),
            protocols: Protocols::default(),
            api,
            websocket,
            stop_diagnostics: Notify::new(),
        })
    }

    pub(super) fn observe_protocol(&self, stats: &mut TransportStats) {
        self.protocols.pricing.publish(&mut stats.pricing.protocol);
        self.protocols.publish.publish(&mut stats.publish.protocol);
        self.protocols.config.publish(&mut stats.config.protocol);
        self.protocols.board.publish(&mut stats.board.protocol);
    }

    pub(super) fn reset_protocols(&self) {
        let Protocols {
            config,
            board,
            pricing,
            publish,
        } = &self.protocols;
        for lane in [config, board, pricing, publish] {
            lane.0.store(0, Ordering::Relaxed);
        }
    }

    fn pool(builder: ClientBuilder, mode: HttpMode) -> reqwest::Result<Client> {
        match mode {
            HttpMode::Auto => builder,
            HttpMode::Http1 => builder.http1_only(),
            HttpMode::Http2 => builder.http2_prior_knowledge(),
        }
        .no_proxy()
        .redirect(redirect::Policy::none())
        .retry(retry::never())
        .connect_timeout(CONNECT)
        .timeout(Duration::from_secs(20))
        .gzip(true)
        .build()
    }

    fn work_pool(&self, select: impl FnOnce(&WorkPools) -> &Client) -> &Client {
        // Hyper coalesces concurrent dials before TLS only in HTTP/2-only mode.
        // The flag selects between immutable pools; it publishes no other state.
        let Some(pools) = &self.multiplexed else {
            return &self.http;
        };
        if let Some(fallback) = &pools.fallback {
            if pools.refused.load(Ordering::Relaxed) {
                return fallback;
            }
            if !self.negotiated_h2.load(Ordering::Relaxed) {
                return &self.http;
            }
        }
        select(pools)
    }

    fn work_error(&self, error: &anyhow::Error) {
        if let Some(pools) = &self.multiplexed
            && pools.fallback.is_some()
            && protocol_refused(error)
        {
            // A cached config socket may still speak HTTP/2. Force HTTP/1.1
            // for subsequent work on this client, never replay this POST.
            pools.refused.store(true, Ordering::Relaxed);
        }
    }

    fn observe(&self, response: &Response, protocol: Option<&Protocol>) -> Result<()> {
        let version = response.version();
        if let Some(observed) = protocol {
            observed.record(version);
        }
        // HTTP/1-only clients can still receive HTTP/1.0. Preserve definitive refusals.
        let compatible = match self.mode {
            HttpMode::Auto => true,
            HttpMode::Http1 => version == Version::HTTP_11,
            HttpMode::Http2 => version == Version::HTTP_2,
        };
        ensure!(
            compatible || response.status() != StatusCode::OK,
            InvalidResponse::Protocol
        );
        Ok(())
    }

    async fn get(
        &self,
        pool: &Client,
        path: &str,
        protocol: Option<&Protocol>,
    ) -> Result<Response> {
        let response = pool
            .get(format!("{}/{path}", self.api))
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;
        self.observe(&response, protocol)?;
        match response.status() {
            StatusCode::OK => Ok(response),
            StatusCode::TOO_MANY_REQUESTS => {
                bail!(HttpFailure::Throttled(retry_delay(response.headers())))
            }
            StatusCode::FORBIDDEN => bail!(HttpFailure::Forbidden(get_denial(response).await)),
            status => {
                let endpoint = path.split_once('?').map_or(path, |(name, _)| name);
                bail!(HttpFailure::Get(status, endpoint.into()))
            }
        }
    }

    async fn settings(&self) -> Result<(Settings, usize)> {
        let response = self
            .get(&self.http, "config", Some(&self.protocols.config))
            .await?;
        let negotiated = response.version() == Version::HTTP_2;
        let settings: Settings = serde_json::from_slice(&body(response).await?)
            .context("Invalid Canvas configuration")?;
        settings
            .validate()
            .context(Decode("Invalid Canvas configuration"))?;
        let count = settings.pixel_count()?;
        self.negotiated_h2.store(negotiated, Ordering::Relaxed);
        Ok((settings, count))
    }

    pub(super) async fn prepare_refresh(self: &Arc<Self>) -> Result<Refresh> {
        let (settings, count) = self.settings().await?;
        Ok(Refresh {
            config: settings.config,
            size: (settings.width, settings.height),
            source: Source::Remote(Arc::clone(self), count),
        })
    }

    pub(super) async fn read_colors(&self, rgb: &mut [[u8; 3]]) -> Result<()> {
        let response = self
            .get(&self.layers, "board", Some(&self.protocols.board))
            .await?;
        read_exact(response, rgb.as_flattened_mut()).await
    }

    pub(super) async fn snapshot(&self) -> Result<(Config, Board)> {
        let (settings, count) = self.settings().await?;
        let mut rgb = vec![[0; 3]; count];
        let (pixels, heat) = tokio::join!(
            self.read_colors(&mut rgb),
            self.heat(count, settings.config.base_bits)
        );
        let board = Board {
            width: settings.width,
            height: settings.height,
            rgb,
            heat: resolve_layers(pixels, heat)?,
        };
        Ok((settings.config, board))
    }

    async fn heat(&self, count: usize, base: u8) -> Result<Vec<u8>> {
        let response = self.get(&self.layers, "heat", None).await?;
        let mut map = vec![0; count];
        read_exact(response, &mut map).await?;
        ensure!(
            map.iter().all(|&extra| base.saturating_add(extra) <= 34),
            "Invalid Canvas heat"
        );
        Ok(map)
    }

    pub(super) async fn challenge(&self, pixel: Pixel) -> Result<Challenge> {
        let response = self
            .get(
                self.work_pool(|pools| &pools.prices),
                &format!("challenge?x={}&y={}", pixel.x, pixel.y),
                Some(&self.protocols.pricing),
            )
            .await
            .inspect_err(|error| self.work_error(error))?;
        let Price { bits, kib, epoch } =
            serde_json::from_slice(&body(response).await?).context("Invalid Canvas challenge")?;
        validate_work(bits, kib).context(Decode("Invalid Canvas challenge"))?;
        Ok(Challenge {
            epoch: FromHex::from_hex(epoch).context(Decode("Expected a 16-byte Canvas epoch"))?,
            bits,
            kib,
        })
    }

    pub(super) fn stop_diagnostics(&self) {
        self.stop_diagnostics.notify_waiters();
    }

    pub(super) async fn paint(&self, attempt: Attempt<'_>) -> Result<Reply> {
        validate_work(attempt.challenge.bits, attempt.challenge.kib)?;
        let payload = Submission::from(attempt);
        // Register before handoff: notify_waiters also reaches unpolled Notified futures.
        let stopped = self.stop_diagnostics.notified();
        let response = self
            .work_pool(|pools| &pools.paints)
            .post(format!("{}/paint", self.api))
            .json(&payload)
            .send()
            .await
            .map_err(anyhow::Error::from)
            .inspect_err(|error| self.work_error(error))?;
        self.observe(&response, Some(&self.protocols.publish))?;
        classify(response, stopped).await
    }

    /// cancel-safe: yes; dropping the receiver discards the connection and its partial frame.
    pub(super) async fn listen(&self, sender: &mpsc::Sender<Update>) -> Result<()> {
        let config = socket_limits();
        let connect = connect_async_with_config(self.websocket.as_str(), Some(config), false);
        let (mut socket, _) = match timeout(CONNECT, connect).await? {
            Ok(pair) => pair,
            Err(error) => return handshake_failed(error, sender),
        };
        sender.try_send(Update::Connected)?;
        while let Some(message) = timeout(IDLE, socket.next()).await? {
            match message? {
                Message::Text(text) => dispatch(&text, sender)?,
                Message::Ping(_) => timeout(CONNECT, socket.flush()).await??,
                Message::Pong(_) => {}
                Message::Close(_) => break,
                Message::Binary(_) | Message::Frame(_) => bail!("Expected Canvas text frame"),
            }
        }
        Ok(())
    }
}

impl Settings {
    fn validate(&self) -> Result<()> {
        ensure!(
            self.pow
                .as_deref()
                .is_none_or(|algorithm| algorithm == "argon2id"),
            "Unsupported Canvas algorithm"
        );
        validate_work(self.config.base_bits, self.config.pow_kib)?;
        ensure!(
            self.config.base_bits <= 24
                && self.config.ends_at.len() <= 128
                && !self.config.ends_at.contains(char::is_control),
            "Invalid Canvas settings"
        );
        Ok(())
    }

    fn pixel_count(&self) -> Result<usize> {
        let range = 1..=0x0001_0000;
        ensure!(
            range.contains(&self.width) && range.contains(&self.height),
            Decode("Invalid Canvas dimensions")
        );
        usize::try_from(self.width)?
            .checked_mul(usize::try_from(self.height)?)
            .filter(|&count| count <= MAX_PIXELS)
            .context(Decode("Canvas exceeds pixel limit"))
    }
}

type OptionalHeat = Option<Vec<u8>>;

fn resolve_layers(pixels: Result<()>, heat: Result<Vec<u8>>) -> Result<OptionalHeat> {
    // A permanent ban on either layer outranks even a simultaneous rate limit.
    let (board, map) = match (pixels, heat) {
        (Err(error), _) | (_, Err(error)) if forbidden(&error) => return Err(error),
        layers => layers,
    };
    let limits = [board.as_ref().err(), map.as_ref().err()];
    if let Some(delay) = limits.into_iter().flatten().filter_map(retry_after).max() {
        bail!(HttpFailure::Throttled(delay));
    }
    board.context("Invalid Canvas RGB board")?;
    Ok(map.ok())
}

/// cancel-safe: yes; only the optional reason is discarded, never the refusal.
async fn refusal_body(response: Response) -> Vec<u8> {
    // A slow or malformed diagnostic must not hide a definitive refusal.
    match timeout(Duration::from_millis(500), body(response)).await {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(_)) | Err(_) => Vec::new(),
    }
}

async fn get_denial(response: Response) -> &'static str {
    // GET errors may echo a request URL even inside an error field.
    let bytes = refusal_body(response).await;
    let known = ["board closed", "event ended", "Canvas is closed"];
    let message = reason(&bytes, "");
    known
        .into_iter()
        .find(|text| text.as_bytes() == bytes || *text == message)
        .unwrap_or("Canvas is closed")
}

async fn conflict(
    diagnostic: impl Future<Output = Vec<u8>>,
    stopped: impl Future<Output = ()>,
) -> Conflict {
    let bytes = tokio::select! {
        biased;
        () = stopped => return Conflict::default(),
        bytes = diagnostic => bytes,
    };
    let Ok(payload) = serde_json::from_slice::<Value>(&bytes) else {
        return Conflict::default();
    };
    // Ignore malformed fields independently, and never use the raw body as a reason.
    let bits = payload
        .get("bits")
        .and_then(Value::as_u64)
        .and_then(|difficulty| u8::try_from(difficulty).ok());
    let reason = ["error", "message"]
        .into_iter()
        .find_map(|key| safe_text(payload.get(key)?.as_str()?));
    Conflict { bits, reason }
}

async fn classify(response: Response, stopped: impl Future<Output = ()>) -> Result<Reply> {
    Ok(match response.status() {
        StatusCode::OK => {
            // A truncated response, even after seeing headers, needs reconciliation.
            let _ack = body(response).await?;
            Reply::Accepted
        }
        StatusCode::BAD_REQUEST => Reply::Invalid(reason(
            &refusal_body(response).await,
            "Canvas rejected the request",
        )),
        StatusCode::FORBIDDEN => {
            Reply::Closed(reason(&refusal_body(response).await, "Canvas is closed"))
        }
        StatusCode::CONFLICT => Reply::Conflict(conflict(refusal_body(response), stopped).await),
        StatusCode::TOO_MANY_REQUESTS => Reply::Limited(retry_delay(response.headers())),
        status if status.is_server_error() => Reply::Server(status.as_u16()),
        status => bail!(HttpFailure::Paint(status)),
    })
}

fn handshake_failed(error: SocketError, sender: &mpsc::Sender<Update>) -> Result<()> {
    if let SocketError::Http(response) = &error {
        let refusal = match response.status() {
            StatusCode::FORBIDDEN => Update::Forbidden,
            StatusCode::TOO_MANY_REQUESTS => Update::Limited(retry_delay(response.headers())),
            _ => return Err(error.into()),
        };
        // This is the first and only message; dropping the sender preserves the queued refusal.
        sender.try_send(refusal)?;
        return Ok(());
    }
    Err(error.into())
}

fn socket_limits() -> WebSocketConfig {
    WebSocketConfig::default()
        .max_message_size(Some(256 * 1024))
        .max_frame_size(Some(256 * 1024))
}

fn dispatch(text: &str, sender: &mpsc::Sender<Update>) -> Result<()> {
    for line in text.lines() {
        let change = match line {
            "ping" | "" => continue,
            "reload" => Update::Reload,
            _ => Update::Pixel(parse_pixel(line)?),
        };
        sender.try_send(change)?;
    }
    Ok(())
}

fn parse_pixel(line: &str) -> Result<Pixel> {
    let mut fields = line.split(',');
    Ok(Pixel {
        x: fields.next().context("Missing x")?.parse()?,
        y: fields.next().context("Missing y")?.parse()?,
        rgb: FromHex::from_hex(fields.next().context("Missing RGB")?)?,
    })
}

async fn read_exact(mut response: Response, mut dest: &mut [u8]) -> Result<()> {
    // Bound the *decompressed* body, including chunked gzip responses without a length.
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(reqwest::Error::without_url)?
    {
        let (prefix, rest) = dest
            .split_at_mut_checked(chunk.len())
            .context(Decode("Oversized Canvas response"))?;
        prefix.copy_from_slice(&chunk);
        dest = rest;
    }
    ensure!(dest.is_empty(), Decode("Truncated Canvas response"));
    Ok(())
}

/// cancel-safe: yes; cancellation drops the response and its partial body together.
async fn body(mut response: Response) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(reqwest::Error::without_url)?
    {
        ensure!(
            bytes.len().saturating_add(chunk.len()) <= MAX_JSON,
            Decode("Canvas response too large")
        );
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

fn reason(bytes: &[u8], fallback: &str) -> String {
    #[derive(Deserialize)]
    struct Rejection {
        #[serde(alias = "message")]
        error: String,
    }
    serde_json::from_slice::<Rejection>(bytes)
        .ok()
        .and_then(|rejection| safe_text(&rejection.error))
        .unwrap_or_else(|| fallback.into())
}

fn safe_text(text: &str) -> Option<String> {
    let message: String = text
        .chars()
        .filter(|letter| !letter.is_control())
        .take(256)
        .collect();
    (!message.trim().is_empty()).then_some(message)
}

fn retry_delay(headers: &HeaderMap) -> Duration {
    let retry_header = headers
        .get(RETRY_AFTER)
        .and_then(|header| header.to_str().ok());
    if let Some(raw) = retry_header {
        if let Ok(seconds) = raw.parse::<u64>() {
            return Duration::from_secs(seconds);
        }
        if let Ok(date) = httpdate::parse_http_date(raw) {
            return date.duration_since(SystemTime::now()).unwrap_or_default();
        }
    }
    Duration::from_secs(60)
}

#[cfg(test)]
mod tests;
