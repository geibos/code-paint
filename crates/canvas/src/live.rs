use crate::{Attempt, Config, Refresh, Reply, Source, Update, validate_work};
use anyhow::{Context as _, Result, bail, ensure};
use core::{fmt, net::SocketAddr, time::Duration};
use futures_util::{SinkExt as _, StreamExt as _};
use hex::FromHex;
use model::{Board, Challenge, Pixel};
use reqwest::{
    Client, ClientBuilder, Response, StatusCode,
    header::{HeaderMap, RETRY_AFTER},
    redirect, retry,
};
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::SystemTime};
use tokio::{sync::mpsc, time::timeout};
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{Error as SocketError, Message, protocol::WebSocketConfig},
};

const MAX_JSON: usize = 16 * 1024;
const MAX_PIXELS: usize = 16 * 1024 * 1024;
const CONNECT: Duration = Duration::from_secs(8);
const IDLE: Duration = Duration::from_secs(60);

#[derive(Debug)]
struct Throttled(Duration);

impl fmt::Display for Throttled {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Canvas HTTP 429: retry after {} s", self.0.as_secs_f64())
    }
}

#[derive(Debug)]
struct Forbidden(String);

impl fmt::Display for Forbidden {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Canvas HTTP 403: {}", self.0)
    }
}

/// Return whether this Canvas GET failed permanently with a server prohibition.
#[must_use]
pub fn forbidden(error: &anyhow::Error) -> bool {
    error.is::<Forbidden>()
}

/// Retrieve the server's wait interval from a rate-limited Canvas GET, even with added context.
#[must_use]
pub fn retry_after(error: &anyhow::Error) -> Option<Duration> {
    error.downcast_ref::<Throttled>().map(|limited| limited.0)
}

pub(super) struct Remote {
    http: Client,
    api: String,
    websocket: String,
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

impl Remote {
    pub(super) fn live() -> Result<Self> {
        Self::new(
            "https://canvas.bandwidthyt.com/api".into(),
            "wss://canvas.bandwidthyt.com/api/ws".into(),
            Client::builder(),
        )
    }

    pub(super) fn local(base: &str) -> Result<Self> {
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
        // Idle keep-alives also consume the loopback server's connection budget.
        Self::new(
            format!("http://{addr}/api"),
            format!("ws://{addr}/api/ws"),
            Client::builder().pool_max_idle_per_host(8),
        )
    }

    fn new(api: String, websocket: String, builder: ClientBuilder) -> Result<Self> {
        let http = builder
            .no_proxy()
            .redirect(redirect::Policy::none())
            .retry(retry::never())
            .connect_timeout(CONNECT)
            .timeout(Duration::from_secs(20))
            .gzip(true)
            .build()?;
        Ok(Self {
            http,
            api,
            websocket,
        })
    }

    async fn get(&self, path: &str) -> Result<Response> {
        let response = self.http.get(format!("{}/{path}", self.api)).send().await?;
        if response.status() == StatusCode::TOO_MANY_REQUESTS {
            bail!(Throttled(retry_delay(response.headers())));
        }
        if response.status() == StatusCode::FORBIDDEN {
            bail!(Forbidden(denial_reason(response).await));
        }
        ensure!(
            response.status() == StatusCode::OK,
            "Canvas {path}: {}",
            response.status()
        );
        Ok(response)
    }

    async fn settings(&self) -> Result<(Settings, usize)> {
        let settings: Settings = serde_json::from_slice(&body(self.get("config").await?).await?)
            .context("Invalid Canvas configuration")?;
        settings.validate()?;
        let count = settings.pixel_count()?;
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
        read_exact(self.get("board").await?, rgb.as_flattened_mut()).await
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
        let response = self.get("heat").await?;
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
            .get(&format!("challenge?x={}&y={}", pixel.x, pixel.y))
            .await?;
        let Price { bits, kib, epoch } =
            serde_json::from_slice(&body(response).await?).context("Invalid Canvas challenge")?;
        validate_work(bits, kib)?;
        Ok(Challenge {
            epoch: FromHex::from_hex(epoch).context("Expected a 16-byte Canvas epoch")?,
            bits,
            kib,
        })
    }

    pub(super) async fn paint(&self, attempt: Attempt<'_>) -> Result<Reply> {
        validate_work(attempt.challenge.bits, attempt.challenge.kib)?;
        let payload = Submission {
            column: attempt.pixel.x,
            row: attempt.pixel.y,
            color: hex::encode(attempt.pixel.rgb),
            epoch: hex::encode(attempt.challenge.epoch),
            nonce: attempt.nonce,
            name: attempt.name,
        };
        let response = self
            .http
            .post(format!("{}/paint", self.api))
            .json(&payload)
            .send()
            .await?;
        classify(response).await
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
            "Invalid Canvas dimensions"
        );
        usize::try_from(self.width)?
            .checked_mul(usize::try_from(self.height)?)
            .filter(|&count| count <= MAX_PIXELS)
            .context("Canvas exceeds pixel limit")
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
        bail!(Throttled(delay));
    }
    board.context("Invalid Canvas RGB board")?;
    Ok(map.ok())
}

async fn denial_reason(response: Response) -> String {
    // A read failure must never turn an explicit stop into a retryable error.
    let bytes = body(response).await.unwrap_or_default();
    reason(&bytes, "Canvas is closed")
}

async fn classify(response: Response) -> Result<Reply> {
    Ok(match response.status() {
        StatusCode::OK => {
            // A truncated response, even after seeing headers, needs reconciliation.
            let _ack = body(response).await?;
            Reply::Accepted
        }
        StatusCode::BAD_REQUEST => Reply::Invalid(reason(
            &body(response).await?,
            "Canvas rejected the request",
        )),
        StatusCode::FORBIDDEN => Reply::Closed(denial_reason(response).await),
        StatusCode::CONFLICT => Reply::Conflict,
        StatusCode::TOO_MANY_REQUESTS => Reply::Limited(retry_delay(response.headers())),
        status if status.is_server_error() => Reply::Server(status.as_u16()),
        status => bail!("Unexpected Canvas paint status: {status}"),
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
    while let Some(chunk) = response.chunk().await? {
        let (prefix, rest) = dest
            .split_at_mut_checked(chunk.len())
            .context("Oversized Canvas response")?;
        prefix.copy_from_slice(&chunk);
        dest = rest;
    }
    ensure!(dest.is_empty(), "Truncated Canvas response");
    Ok(())
}

async fn body(mut response: Response) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        ensure!(
            bytes.len().saturating_add(chunk.len()) <= MAX_JSON,
            "Canvas response too large"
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
    let error = serde_json::from_slice::<Rejection>(bytes).map_or_else(
        |_| String::from_utf8_lossy(bytes).into_owned(),
        |rejection| rejection.error,
    );
    let message: String = error
        .chars()
        .filter(|letter| !letter.is_control())
        .take(256)
        .collect();
    if message.trim().is_empty() {
        fallback.into()
    } else {
        message
    }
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
