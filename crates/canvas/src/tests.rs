use super::{
    Client, Conflict, Reply, Update, failure_kind, forbidden, http_status, retry_after, serve,
    simulator, transport_failure,
};
use anyhow::{Context as _, Result, ensure};
use axum::{
    Json, Router,
    extract::{
        Query,
        ws::{Message, WebSocketUpgrade},
    },
    http::{Request, StatusCode, header},
    response::{IntoResponse as _, Response},
    routing::{get, post},
};
use core::{future::ready, time::Duration};
use futures_util::StreamExt as _;
use h2::client::handshake;
use model::{Challenge, HttpMode, Pixel, TransportStats};
use reqwest::redirect::Policy;
use serde_json::{Value, json};
use std::collections::HashMap;
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinHandle,
    time::{advance, pause, timeout},
};

#[test]
fn windows_share_the_file_budget_and_reserve_control_connections() {
    assert_eq!(super::request_limit(256), 32, "low descriptor limit");
    assert_eq!(
        super::request_limit(1024),
        416,
        "leave space for LAN, DB and feed"
    );
    assert_eq!(super::request_limit(2240), 1024, "two full windows");
    assert_eq!(
        super::request_limit(usize::MAX),
        1024,
        "bounded on unlimited systems"
    );
}

const PIXEL: Pixel = Pixel {
    x: 10,
    y: 20,
    rgb: [255, 136, 0],
};
// Node crypto.argon2Sync, Argon2id v19, memory=64, passes=1, parallelism=1.
// Epoch 15 zeros followed by 01: nonce 0 gives d149a586..., 6 gives 04fbaed2..., 20 gives 01b295d5....
const BLUE: Pixel = Pixel {
    x: 2,
    y: 3,
    rgb: [0, 0, 255],
};
const VALID: u64 = 6;
const OTHER_VALID: u64 = 20;
const DEADLINE: Duration = Duration::from_secs(3);
// Saturate the real accept loop without requiring hundreds of test-process file descriptors.
const TEST_CONNECTIONS: u16 = 16;
const ROTATION: Duration = Duration::from_secs(61);

#[tokio::test(start_paused = true)]
async fn late_first_read_does_not_extend_previous_epoch() -> Result<()> {
    let client = Client::dry();
    let price = client.challenge(PIXEL).await?;
    advance(Duration::from_secs(119)).await;
    let second = client.challenge(PIXEL).await?;
    ensure!(second.epoch != price.epoch, "first rotation missed");
    advance(Duration::from_secs(1)).await;
    let reply = client.paint(PIXEL, price, VALID, "abc").await?;
    ensure!(
        matches!(reply, Reply::Conflict(_)),
        "old epoch was extended past 120s"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn skipped_epochs_match_regular_reads() -> Result<()> {
    let idle = Client::dry();
    let active = Client::dry();
    for _ in 0..3 {
        advance(Duration::from_secs(60)).await;
        let _price = active.challenge(PIXEL).await?;
    }
    let observed = idle.challenge(PIXEL).await?;
    ensure!(
        observed == active.challenge(PIXEL).await?,
        "epoch depends on polling"
    );
    Ok(())
}

#[tokio::test]
async fn rejected_handshake_never_signals_ready() -> Result<()> {
    let app = Router::new().route("/api/ws", get(async || StatusCode::SERVICE_UNAVAILABLE));
    let server = Server::start(Some(app)).await?;
    let mut stream = server.client.listen();
    ensure!(
        timeout(DEADLINE, stream.recv()).await?.is_none(),
        "premature ready"
    );
    Ok(())
}

#[tokio::test]
async fn handshake_refusal_is_delivered_once_before_disconnect() -> Result<()> {
    let wait = Update::Limited(Duration::from_secs(123));
    for (status, expected) in [
        (StatusCode::FORBIDDEN, Update::Forbidden),
        (StatusCode::TOO_MANY_REQUESTS, wait),
    ] {
        let server = Server::start(Some(denied("/api/ws", status))).await?;
        let mut stream = server.client.listen();
        let first = timeout(DEADLINE, stream.recv()).await?;
        ensure!(first == Some(expected), "missing refusal for {status}");
        let last = timeout(DEADLINE, stream.recv()).await?;
        ensure!(last.is_none(), "unexpected event after handshake refusal");
    }
    Ok(())
}

#[tokio::test]
async fn rejects_non_loopback_endpoints() -> Result<()> {
    for url in [
        "http://example.org:80",
        "http://127.0.0.1:80@example.org",
        "http://[::]:80",
        "http://192.168.1.1:80",
        "http://127.0.0.1:80/path",
        "http://127.0.0.1:80?url=external",
    ] {
        for mode in [HttpMode::Auto, HttpMode::Http1, HttpMode::Http2] {
            ensure!(Client::local(url, mode).is_err(), "accepted {url}");
        }
    }
    let rejected = timeout(DEADLINE, serve("0.0.0.0:0".parse()?)).await?;
    ensure!(rejected.is_err(), "exposed simulator on LAN");
    Ok(())
}

#[tokio::test]
async fn invalid_proofs_do_not_change_dry_board() -> Result<()> {
    let client = Client::dry();
    let price = client.challenge(PIXEL).await?;
    let cheap = Challenge { bits: 1, ..price };
    let forged = Challenge {
        kib: 64 * 1024,
        ..price
    };
    for (challenge, nonce, name) in [
        (price, 0, "abc"),
        (price, VALID, "bad/name"),
        (cheap, 0, "abc"),
        (forged, VALID, "abc"),
    ] {
        let reply = client.paint(PIXEL, challenge, nonce, name).await?;
        ensure!(reply != Reply::Accepted, "accepted invalid work");
    }
    let modified = client.snapshot().await?.1.matches(PIXEL);
    ensure!(!modified, "bad proof modified board");
    Ok(())
}

#[tokio::test]
async fn dry_rejects_points_outside_board() -> Result<()> {
    let client = Client::dry();
    let outside = Pixel { x: 1024, ..PIXEL };
    ensure!(
        client.challenge(outside).await.is_err(),
        "invalid coordinates"
    );
    Ok(())
}

#[tokio::test]
async fn dry_board_shares_updates_with_clones_only() -> Result<()> {
    let client = Client::dry();
    let mut updates = client.listen();
    let ready = timeout(DEADLINE, updates.recv()).await?;
    ensure!(
        ready == Some(Update::Connected),
        "dry subscription not ready"
    );
    let price = client.challenge(PIXEL).await?;
    let reply = client.clone().paint(PIXEL, price, VALID, "a_B. 9-").await?;
    ensure!(reply == Reply::Accepted, "known proof rejected");
    let update = timeout(DEADLINE, updates.recv()).await?;
    ensure!(update == Some(Update::Pixel(PIXEL)), "missing local event");
    ensure!(client.snapshot().await?.1.matches(PIXEL), "missing paint");
    ensure!(
        !Client::dry().snapshot().await?.1.matches(PIXEL),
        "shared runs"
    );
    Ok(())
}

#[tokio::test]
async fn rejects_replayed_proof_even_at_new_price() -> Result<()> {
    let client = Client::dry();
    let price = client.challenge(PIXEL).await?;
    let paid = client.paint(PIXEL, price, VALID, "abc").await?;
    ensure!(paid == Reply::Accepted, "known proof rejected");
    // The same nonce also meets the increased price. Changing author must not reset spending.
    for challenge in [price, client.challenge(PIXEL).await?] {
        let replay = client.paint(PIXEL, challenge, VALID, "other").await?;
        ensure!(matches!(replay, Reply::Conflict(_)), "reused proof");
    }
    Ok(())
}

struct Server {
    base: String,
    client: Client,
    task: JoinHandle<Result<()>>,
}

impl Server {
    async fn start(router: Option<Router>) -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let base = format!("http://{}", listener.local_addr()?);
        let client = Client::local(&base, HttpMode::Auto)?;
        let task = tokio::spawn(async move {
            if let Some(app) = router {
                axum::serve(listener, app).await?;
                Ok(())
            } else {
                simulator::run(listener, usize::from(TEST_CONNECTIONS)).await
            }
        });
        Ok(Self { base, client, task })
    }

    async fn control(&self, action: Value) -> Result<()> {
        let _response = reqwest::Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .build()?
            .post(format!("{}/sim", self.base))
            .json(&action)
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn config(width: u32, height: u32) -> Router {
    let settings = json!({"width":width,"height":height,"base_bits":16,"pow_kib":2048,
        "read_only":false,"ends_at":"2027-01-01T00:00:00Z","pow":"argon2id"});
    Router::new().route("/api/config", get(move || ready(Json(settings.clone()))))
}

fn board_fixture(rgb: Vec<u8>) -> Router {
    config(2, 1).route("/api/board", get(move || ready(rgb.clone())))
}

#[tokio::test]
async fn rejects_truncated_and_oversized_rgb_but_allows_missing_heat() -> Result<()> {
    for rgb in [vec![0; 5], vec![0; 7]] {
        let server = Server::start(Some(board_fixture(rgb))).await?;
        let read = server.client.snapshot().await;
        let error = read.err().context("accepted invalid RGB length")?;
        ensure!(failure_kind(&error) == "decode", "bad RGB category");
    }
    let server = Server::start(Some(board_fixture(vec![1, 2, 3, 4, 5, 6]))).await?;
    let (settings, board) = server.client.snapshot().await?;
    ensure!(settings.pow_kib == 2048, "incorrect config");
    ensure!(board.rgb == [[1, 2, 3], [4, 5, 6]], "changed row order");
    ensure!(board.heat.is_none(), "invented a heat map");
    Ok(())
}

#[tokio::test]
async fn rejects_untrusted_dimensions_before_reading_pixels() -> Result<()> {
    let server = Server::start(Some(config(4097, 4096))).await?;
    let rejected = server.client.snapshot().await;
    ensure!(
        matches!(rejected, Err(error) if error.to_string().contains("pixel limit")
            && failure_kind(&error) == "decode"),
        "missing size limit"
    );
    Ok(())
}

const EPOCH: &str = "000102030405060708090a0b0c0d0e0f";
type Coordinates = HashMap<String, u16>;
async fn serve_price(Query(coords): Query<Coordinates>) -> Response {
    if coords.get("x") != Some(&10) || coords.get("y") != Some(&20) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    Json(json!({"epoch":EPOCH,"bits":23,"kib":512})).into_response()
}

async fn accept_submission(Json(payload): Json<Value>) -> StatusCode {
    let wire = json!({"x":10,"y":20,"name":"abc","nonce":u64::MAX,"epoch":EPOCH,"color":"ff8800"});
    if payload == wire {
        StatusCode::OK
    } else {
        StatusCode::BAD_REQUEST
    }
}

#[tokio::test]
async fn respects_dynamic_challenge_and_wire_encoding() -> Result<()> {
    let app = Router::new()
        .route("/api/challenge", get(serve_price))
        .route("/api/paint", post(accept_submission));
    let server = Server::start(Some(app)).await?;
    let current = server.client.challenge(PIXEL).await?;
    let expected = Challenge {
        bits: 23,
        kib: 512,
        epoch: [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15],
    };
    ensure!(current == expected, "wrong challenge");
    let reply = server.client.paint(PIXEL, current, u64::MAX, "abc").await?;
    ensure!(reply == Reply::Accepted, "wire format");
    Ok(())
}

#[tokio::test]
async fn rejects_bad_challenge_before_scheduling() -> Result<()> {
    for (epoch, bits, kib) in [
        ("beef", 3, 64),
        ("zz112233445566778899aabbccddeeff", 3, 64),
        (EPOCH, 0, 64),
        (EPOCH, 35, 64),
        (EPOCH, 3, 65),
        (EPOCH, 3, 128 * 1024),
    ] {
        let price = async move || Json(json!({"epoch":epoch,"bits":bits,"kib":kib}));
        let app = Router::new().route("/api/challenge", get(price));
        let server = Server::start(Some(app)).await?;
        let result = server.client.challenge(PIXEL).await;
        let error = result.err().context("accepted invalid price or epoch")?;
        ensure!(failure_kind(&error) == "decode", "wrong price category");
        ensure!(
            http_status(&error).is_none(),
            "bad payload reported as HTTP failure"
        );
    }
    Ok(())
}

#[tokio::test]
async fn paint_does_not_follow_redirects() -> Result<()> {
    let redirect = async || {
        (
            StatusCode::TEMPORARY_REDIRECT,
            [(header::LOCATION, "/trap")],
        )
    };
    let app = Router::new()
        .route("/api/paint", post(redirect))
        .route("/trap", post(async || StatusCode::OK));
    let server = Server::start(Some(app)).await?;
    let price = Client::dry().challenge(PIXEL).await?;
    let response = server.client.paint(PIXEL, price, VALID, "abc").await;
    let error = response.err().context("redirect followed")?;
    ensure!(http_status(&error) == Some(307), "lost redirect status");
    let mut stats = TransportStats::default();
    server.client.observe_protocol(&mut stats);
    ensure!(stats.publish.protocol == Some(HttpMode::Http1), "lost POST");
    ensure!(stats.pricing.protocol.is_none(), "invented GET");
    Ok(())
}

async fn batch(upgrade: WebSocketUpgrade) -> Response {
    upgrade.on_upgrade(async |mut socket| {
        let lines = "ping\n10,20,ff8800,abc\n2,3,0000FF,\nreload\n";
        let _ = socket.send(Message::Text(lines.into())).await;
        let _ = socket.send(Message::Close(None)).await;
    })
}

#[tokio::test]
async fn parses_batched_updates_reload_ping_and_disconnect() -> Result<()> {
    let app = Router::new().route("/api/ws", get(batch));
    let server = Server::start(Some(app)).await?;
    let mut updates = server.client.listen();
    for expected in [
        Some(Update::Connected),
        Some(Update::Pixel(PIXEL)),
        Some(Update::Pixel(BLUE)),
        Some(Update::Reload),
        None,
    ] {
        ensure!(
            timeout(DEADLINE, updates.recv()).await? == expected,
            "lost or reordered change"
        );
    }
    Ok(())
}

async fn ensure_bad_work_rejected(client: &Client, price: Challenge) -> Result<()> {
    let bad = client.paint(PIXEL, price, 0, "abc").await?;
    ensure!(
        matches!(bad,Reply::Invalid(reason) if !reason.is_empty()),
        "accepted bad work"
    );
    Ok(())
}

#[tokio::test]
async fn idle_quotes_leave_room_for_the_simulator_control_channel() -> Result<()> {
    use futures_util::future::join_all;
    let server = Server::start(None).await?;
    let columns = 0..TEST_CONNECTIONS;
    let quotes = columns.map(|column| server.client.challenge(Pixel { x: column, ..PIXEL }));
    for quote in timeout(DEADLINE, join_all(quotes)).await? {
        let _price = quote?;
    }
    timeout(DEADLINE, server.control(json!({"read_only": true})))
        .await
        .context("idle quote sockets starved the control request")??;
    let price = server.client.challenge(PIXEL).await?;
    let reply = server.client.paint(PIXEL, price, VALID, "abc").await?;
    ensure!(matches!(reply, Reply::Closed(_)), "control was not applied");
    Ok(())
}

#[tokio::test]
async fn simulator_bounds_board_delay_and_resets_it_independently() -> Result<()> {
    use tokio::time::Instant;
    let server = Server::start(None).await?;
    let client = &server.client;
    let prior = client.snapshot().await?.1;
    server.control(json!({"board_delay_ms": 25})).await?;
    let start = Instant::now();
    let (_, delayed) = timeout(DEADLINE, client.snapshot()).await??;
    ensure!(
        start.elapsed() >= Duration::from_millis(25),
        "missing board delay"
    );
    ensure!(delayed.rgb == prior.rgb, "changed pixels during delay");
    reset_board_delay(&server).await
}

async fn reset_board_delay(server: &Server) -> Result<()> {
    let next = Pixel {
        rgb: [3, 6, 7],
        ..PIXEL
    };
    server
        .control(json!({"board_delay_ms": 0, "pixel": next}))
        .await?;
    ensure!(
        server.client.snapshot().await?.1.matches(next),
        "reset lost the edit"
    );
    let excessive = server.control(json!({"board_delay_ms": 30_001})).await;
    ensure!(excessive.is_err(), "unbounded delay");
    Ok(())
}

#[tokio::test]
async fn simulator_pricing_delay_is_independent_and_persistent() -> Result<()> {
    use tokio::time::Instant;
    let server = Server::start(None).await?;
    let client = &server.client;
    let price = client.challenge(PIXEL).await?;
    server.control(json!({"pricing_delay_ms": 25})).await?;
    for _ in 0..2 {
        let start = Instant::now();
        let quote = timeout(DEADLINE, client.challenge(PIXEL)).await??;
        ensure!(
            start.elapsed() >= Duration::from_millis(25),
            "undelayed price"
        );
        ensure!(quote == price, "delay changed the price");
    }
    Ok(())
}

#[tokio::test]
async fn pricing_delay_preserves_post_limits_and_can_be_reset() -> Result<()> {
    let server = Server::start(None).await?;
    let client = &server.client;
    let price = client.challenge(PIXEL).await?;
    server
        .control(json!({"pricing_delay_ms": 30_000, "status": 429}))
        .await?;
    let invalid = server
        .control(json!({"pricing_delay_ms": 30_001, "status": 403}))
        .await;
    ensure!(invalid.is_err(), "accepted excessive pricing delay");
    let reply = timeout(DEADLINE, client.paint(PIXEL, price, VALID, "abc")).await??;
    ensure!(
        reply == Reply::Limited(Duration::from_secs(60)),
        "lost POST limit"
    );
    server.control(json!({"pricing_delay_ms": 0})).await?;
    let reset = timeout(DEADLINE, client.challenge(PIXEL)).await??;
    ensure!(reset == price, "could not reset pricing delay");
    Ok(())
}

#[tokio::test]
async fn simulator_advertises_a_bounded_h2c_window() -> Result<()> {
    let server = Server::start(None).await?;
    let addr = server.base.strip_prefix("http://").context("not local")?;
    let (sender, driver) = handshake(TcpStream::connect(addr).await?).await?;
    let mut lane = sender.ready().await?;
    let request = Request::get(format!("{}/api/config", server.base)).body(())?;
    let (response, _) = lane.send_request(request, true)?;
    tokio::select! {
        reply = timeout(DEADLINE, response) => ensure!(reply??.status() == StatusCode::OK, "config"),
        _ = driver => anyhow::bail!("HTTP/2 connection closed before reply"),
    }
    ensure!(lane.current_max_send_streams() == 128, "wrong h2c limit");
    Ok(())
}

#[tokio::test]
async fn simulator_supports_both_rest_protocols_with_websocket_updates() -> Result<()> {
    for (mode, expected) in [
        (HttpMode::Auto, HttpMode::Http1),
        (HttpMode::Http1, HttpMode::Http1),
        (HttpMode::Http2, HttpMode::Http2),
    ] {
        let server = Server::start(None).await?;
        let client = Client::local(&server.base, mode)?;
        let mut stream = client.listen();
        let ready = timeout(DEADLINE, stream.recv()).await?;
        ensure!(ready == Some(Update::Connected), "upgrade failed");
        let price = client.challenge(PIXEL).await?;
        let reply = client.paint(PIXEL, price, VALID, "abc").await?;
        ensure!(reply == Reply::Accepted, "paint failed");
        let event = timeout(DEADLINE, stream.recv()).await?;
        ensure!(event == Some(Update::Pixel(PIXEL)), "missing pixel");
        check_board_protocol(&client, expected).await?;
    }
    Ok(())
}

#[tokio::test]
async fn retry_on_an_existing_pool_does_not_reuse_old_protocol_observations() -> Result<()> {
    let server = Server::start(None).await?;
    let _price = server.client.challenge(PIXEL).await?;
    server.client.reset_protocols();
    let _plan = server.client.refresh().await?;
    let mut current = TransportStats::default();
    server.client.observe_protocol(&mut current);
    ensure!(
        current.config.protocol == Some(HttpMode::Http1),
        "missing config"
    );
    ensure!(current.pricing.protocol.is_none(), "stale price");
    current.publish.protocol = Some(HttpMode::Http2);
    server.client.observe_protocol(&mut current);
    ensure!(
        current.publish.protocol == Some(HttpMode::Http2),
        "erased prior response without a newer one"
    );
    Ok(())
}

async fn check_board_protocol(client: &Client, expected: HttpMode) -> Result<()> {
    let (_, board) = client.snapshot().await?;
    ensure!(board.matches(PIXEL), "missing paint");
    let mut stats = TransportStats::default();
    client.observe_protocol(&mut stats);
    for channel in [stats.config, stats.board, stats.pricing, stats.publish] {
        ensure!(channel.protocol == Some(expected), "wrong REST protocol");
    }
    Ok(())
}

#[tokio::test]
async fn simulator_reports_non_success_without_writes() -> Result<()> {
    let server = Server::start(None).await?;
    let client = &server.client;
    let price = client.challenge(PIXEL).await?;
    ensure_bad_work_rejected(client, price).await?;
    for (code, expected) in [
        (403, Reply::Closed("Canvas is closed".into())),
        (409, Reply::Conflict(Conflict::default())),
        (429, Reply::Limited(Duration::from_secs(60))),
        (503, Reply::Server(503)),
    ] {
        server.control(json!({"status":code})).await?;
        let reply = client.paint(PIXEL, price, VALID, "abc").await?;
        ensure!(reply == expected, "wrong HTTP classification: {code}");
    }
    ensure!(
        !client.snapshot().await?.1.matches(PIXEL),
        "fault accepted work"
    );
    Ok(())
}

#[tokio::test]
async fn simulator_loses_response_after_commit_without_implicit_retry() -> Result<()> {
    let server = Server::start(None).await?;
    let client = &server.client;
    let price = client.challenge(PIXEL).await?;
    server.control(json!({"drop_after_accept":true})).await?;
    let write = client.paint(PIXEL, price, VALID, "abc").await;
    let error = write.err().context("ambiguous response accepted")?;
    let failure = transport_failure(&error.context("paint"));
    ensure!(
        matches!(failure, Some("reset" | "read")),
        "lost transport failure after commit"
    );
    let (_, board) = client.snapshot().await?;
    ensure!(board.matches(PIXEL), "missing paint after loss of response");
    let heat = board
        .index(10, 20)
        .and_then(|idx| board.heat.as_ref()?.get(idx));
    ensure!(heat == Some(&1), "replayed paint");
    Ok(())
}

#[tokio::test]
async fn simulator_expires_outstanding_work() -> Result<()> {
    let server = Server::start(None).await?;
    let client = &server.client;
    let price = client.challenge(PIXEL).await?;
    server.control(json!({"expire":true})).await?;
    ensure!(
        price.epoch != client.challenge(PIXEL).await?.epoch,
        "epoch not rotated"
    );
    let reply = client.paint(PIXEL, price, OTHER_VALID, "abc").await?;
    ensure!(
        matches!(reply, Reply::Conflict(details) if details.bits == Some(price.bits)),
        "expired proof accepted or advertised price lost"
    );
    Ok(())
}

#[tokio::test]
async fn simulator_broadcasts_only_committed_pixels() -> Result<()> {
    let server = Server::start(None).await?;
    let uri = format!("{}/api/ws", server.base.replace("http:", "ws:"));
    let (mut socket, _) = tokio_tungstenite::connect_async(uri).await?;
    let client = &server.client;
    let price = client.challenge(PIXEL).await?;
    let reply = client.paint(PIXEL, price, VALID, "abc").await?;
    ensure!(reply == Reply::Accepted, "simulator rejected known proof");
    let event = timeout(DEADLINE, socket.next())
        .await?
        .context("no pixel")??;
    ensure!(event.to_text()?.trim() == "10,20,ff8800,abc", "wire event");
    server.control(json!({"reload":true})).await?;
    let reload = timeout(DEADLINE, socket.next())
        .await?
        .context("no reload")??;
    ensure!(reload.to_text()?.trim() == "reload", "missing reload");
    Ok(())
}

async fn silent(upgrade: WebSocketUpgrade) -> Response {
    upgrade.on_upgrade(async |mut socket| {
        let _ = socket
            .send(Message::Text("10,20,ff8800,\nping".into()))
            .await;
        let _ = socket.recv().await;
    })
}

#[tokio::test]
async fn silent_websocket_invalidates_stream_without_waiting_for_tcp_close() -> Result<()> {
    let app = Router::new().route("/api/ws", get(silent));
    let server = Server::start(Some(app)).await?;
    let mut stream = server.client.listen();
    let ready = timeout(DEADLINE, stream.recv()).await?;
    ensure!(ready == Some(Update::Connected), "no handshake event");
    let first = timeout(DEADLINE, stream.recv()).await?;
    ensure!(first == Some(Update::Pixel(PIXEL)), "not subscribed");
    pause();
    advance(Duration::from_secs(61)).await;
    ensure!(
        timeout(DEADLINE, stream.recv()).await?.is_none(),
        "silent socket reported in sync"
    );
    Ok(())
}

fn feedback(status: StatusCode) -> Router {
    Router::new().route(
        "/api/paint",
        post(async move || {
            (
                status,
                [(header::RETRY_AFTER, "75")],
                Json(json!({"error":"bad color"})),
            )
        }),
    )
}

#[tokio::test]
async fn rate_limit_preserves_server_wait_and_invalid_reports_reason() -> Result<()> {
    let price = Client::dry().challenge(PIXEL).await?;
    for (status, expected) in [
        (
            StatusCode::TOO_MANY_REQUESTS,
            Reply::Limited(Duration::from_secs(75)),
        ),
        (StatusCode::BAD_REQUEST, Reply::Invalid("bad color".into())),
    ] {
        let server = Server::start(Some(feedback(status))).await?;
        let reply = server.client.paint(PIXEL, price, VALID, "abc").await?;
        ensure!(reply == expected, "lost server feedback");
    }
    Ok(())
}

async fn spend_concurrently(client: &Client, price: Challenge) -> Result<()> {
    let (first, second) = tokio::join!(
        client.paint(PIXEL, price, VALID, "abc"),
        client.paint(PIXEL, price, VALID, "def")
    );
    ensure!(
        matches!(
            (first?, second?),
            (Reply::Accepted, Reply::Conflict(_)) | (Reply::Conflict(_), Reply::Accepted)
        ),
        "non-atomic spend"
    );
    Ok(())
}

#[tokio::test]
async fn dry_epoch_accepts_previous_once_but_not_expired_work() -> Result<()> {
    let client = Client::dry();
    let original = client.challenge(PIXEL).await?;
    pause();
    advance(ROTATION).await;
    let current = client.challenge(PIXEL).await?;
    ensure!(original.epoch != current.epoch, "epoch unchanged");
    spend_concurrently(&client, original).await?;
    advance(ROTATION).await;
    let price = client.challenge(PIXEL).await?;
    let expired = Challenge {
        epoch: original.epoch,
        ..price
    };
    let reply = client.paint(PIXEL, expired, OTHER_VALID, "abc").await?;
    ensure!(matches!(reply, Reply::Conflict(_)), "older epoch accepted");
    Ok(())
}

#[tokio::test]
async fn simulator_can_close_and_modify_board_out_of_band() -> Result<()> {
    let server = Server::start(None).await?;
    server
        .control(json!({"pixel":PIXEL,"read_only":true}))
        .await?;
    let (settings, board) = server.client.snapshot().await?;
    ensure!(
        settings.read_only && board.matches(PIXEL),
        "missed competing write or closure"
    );
    let price = server.client.challenge(PIXEL).await?;
    ensure!(price.bits > settings.base_bits, "heat ignored");
    let reply = server.client.paint(PIXEL, price, VALID, "abc").await?;
    ensure!(
        matches!(reply, Reply::Closed(reason) if !reason.is_empty()),
        "closed board accepts writes"
    );
    Ok(())
}

#[tokio::test]
async fn forbidden_preserves_safe_reason_even_when_body_is_oversized() -> Result<()> {
    let price = Client::dry().challenge(PIXEL).await?;
    let rejected = json!({"error":"event\u{1b}\n ended"}).to_string();
    for (body, expected) in [
        (rejected, "event ended"),
        ("a".repeat(17 * 1024), "Canvas is closed"),
    ] {
        let response = move || ready((StatusCode::FORBIDDEN, body.clone()));
        let app = Router::new().route("/api/paint", post(response));
        let server = Server::start(Some(app)).await?;
        let reply = server.client.paint(PIXEL, price, VALID, "abc").await?;
        ensure!(
            reply == Reply::Closed(expected.into()),
            "lost safe rejection reason"
        );
    }
    Ok(())
}

async fn check_conflict(body: String, bits: Option<u8>, reason: Option<String>) -> Result<()> {
    let price = Client::dry().challenge(PIXEL).await?;
    let response = move || ready((StatusCode::CONFLICT, body.clone()));
    let app = Router::new().route("/api/paint", post(response));
    let server = Server::start(Some(app)).await?;
    let reply = server.client.paint(PIXEL, price, VALID, "abc").await?;
    ensure!(
        reply == Reply::Conflict(Conflict { bits, reason }),
        "lost or unsafe conflict details"
    );
    Ok(())
}

#[tokio::test]
async fn conflict_keeps_only_bounded_advisory_fields() -> Result<()> {
    let rejected = json!({"bits":9,"error":"old\n\u{1b} price","nonce":123});
    check_conflict(rejected.to_string(), Some(9), Some("old price".into())).await?;
    let oversized = json!({"bits":256,"message":"é".repeat(300)});
    check_conflict(oversized.to_string(), None, Some("é".repeat(256))).await?;
    let malformed = json!({"bits":12,"error":false});
    check_conflict(malformed.to_string(), Some(12), None).await?;
    let fallback = json!({"error":"\n \t","message":"duplicate"});
    check_conflict(fallback.to_string(), None, Some("duplicate".into())).await
}

#[tokio::test]
async fn invalid_or_oversized_bodies_never_turn_conflicts_into_ambiguous_writes() -> Result<()> {
    let oversized = json!({"bits":9,"message":"a".repeat(17 * 1024)});
    check_conflict(oversized.to_string(), None, None).await?;
    check_conflict(r#"{"error":"secret""#.into(), None, None).await?;
    check_conflict("private response".into(), None, None).await
}

async fn stop_after_handoff(client: &Client, price: Challenge) -> Result<Reply> {
    use core::pin::pin;
    use futures_util::poll;
    let writer = client.clone();
    let mut pending = pin!(writer.paint(PIXEL, price, VALID, "abc"));
    ensure!(poll!(&mut pending).is_pending(), "expected HTTP handoff");
    client.stop_diagnostics();
    timeout(DEADLINE, pending).await?
}

#[tokio::test]
async fn stopping_before_headers_only_skips_diagnostics_for_existing_posts() -> Result<()> {
    let server = Server::start(Some(feedback(StatusCode::CONFLICT))).await?;
    let price = Client::dry().challenge(PIXEL).await?;
    let stopped = stop_after_handoff(&server.client, price).await?;
    ensure!(
        stopped == Reply::Conflict(Conflict::default()),
        "lost late 409 or read its body"
    );
    let resumed = server.client.paint(PIXEL, price, VALID, "abc").await?;
    ensure!(
        matches!(resumed, Reply::Conflict(details) if details.reason.as_deref() == Some("bad color")),
        "lost diagnostics after resume"
    );
    Ok(())
}

#[tokio::test]
async fn stopping_diagnostics_never_converts_a_truncated_ack_to_success() -> Result<()> {
    let server = Server::start(None).await?;
    server.control(json!({"drop_after_accept":true})).await?;
    let price = server.client.challenge(PIXEL).await?;
    let result = stop_after_handoff(&server.client, price).await;
    ensure!(
        result.is_err(),
        "missing acknowledgement treated as success"
    );
    ensure!(
        server.client.snapshot().await?.1.matches(PIXEL),
        "write cancelled"
    );
    Ok(())
}

#[tokio::test]
async fn stopping_diagnostics_preserves_server_limits_and_prohibitions() -> Result<()> {
    let price = Client::dry().challenge(PIXEL).await?;
    for (status, expected) in [
        (StatusCode::FORBIDDEN, Reply::Closed("bad color".into())),
        (
            StatusCode::TOO_MANY_REQUESTS,
            Reply::Limited(Duration::from_secs(75)),
        ),
    ] {
        let server = Server::start(Some(feedback(status))).await?;
        let reply = stop_after_handoff(&server.client, price).await?;
        ensure!(reply == expected, "lost {status} while stopping");
    }
    Ok(())
}

fn stalled_response(status: StatusCode) -> Router {
    use axum::body::{Body, Bytes};
    use futures_util::stream;
    use std::io;
    let response = async move || {
        let body = Body::from_stream(stream::pending::<io::Result<Bytes>>());
        (status, [(header::RETRY_AFTER, "75")], body)
    };
    Router::new().route("/api/paint", post(response))
}

#[tokio::test]
async fn stalled_refusal_body_does_not_hide_the_status() -> Result<()> {
    let price = Client::dry().challenge(PIXEL).await?;
    for (status, expected) in [
        (StatusCode::CONFLICT, Reply::Conflict(Conflict::default())),
        (
            StatusCode::FORBIDDEN,
            Reply::Closed("Canvas is closed".into()),
        ),
        (
            StatusCode::TOO_MANY_REQUESTS,
            Reply::Limited(Duration::from_secs(75)),
        ),
    ] {
        let server = Server::start(Some(stalled_response(status))).await?;
        let reply = timeout(DEADLINE, server.client.paint(PIXEL, price, VALID, "abc")).await??;
        ensure!(reply == expected, "stalled body hid {status}");
    }
    Ok(())
}

fn denied(path: &str, status: StatusCode) -> Router {
    let refusal = async move || (status, [(header::RETRY_AFTER, "123")], "board closed");
    match path {
        "/api/heat" => board_fixture(vec![0; 6]),
        "/api/board" => config(2, 1),
        _ => Router::new(),
    }
    .route(path, get(refusal))
}

async fn get_error(path: &str, status: StatusCode) -> Result<anyhow::Error> {
    let server = Server::start(Some(denied(path, status))).await?;
    let failure = if path == "/api/challenge" {
        server.client.challenge(PIXEL).await.err()
    } else {
        server.client.snapshot().await.err()
    };
    Ok(failure
        .context("missing GET refusal")?
        .context("coordinator"))
}

#[tokio::test]
async fn get_errors_do_not_expose_coordinates_or_unstructured_refusals() -> Result<()> {
    for (status, body) in [
        (StatusCode::BAD_REQUEST, "unavailable"),
        (StatusCode::FORBIDDEN, "private data: /challenge?x=10&y=20"),
        (
            StatusCode::FORBIDDEN,
            r#"{"message":"private data: ?x=10&y=20"}"#,
        ),
    ] {
        let refusal = async move || (status, body);
        let app = Router::new().route("/api/challenge", get(refusal));
        let server = Server::start(Some(app)).await?;
        let result = server.client.challenge(PIXEL).await;
        let error = result.err().context("ignored refusal")?;
        ensure!(http_status(&error) == Some(status.as_u16()), "lost status");
        let rendered = format!("{error:#}");
        ensure!(!rendered.contains("x=10"), "query leaked");
        ensure!(!rendered.contains("private data"), "response body leaked");
    }
    Ok(())
}

#[tokio::test]
async fn response_versions_survive_status_errors_and_are_shared_by_clones() -> Result<()> {
    let server = Server::start(Some(Router::new())).await?;
    let client = server.client.clone();
    let mut stats = TransportStats {
        requested: HttpMode::Http1,
        ..TransportStats::default()
    };
    let _prior = stats.pricing.failures.insert("timeout".into(), 2);
    ensure!(client.refresh().await.is_err(), "expected missing config");
    let price = client.challenge(PIXEL).await;
    let error = price.err().context("expected missing price")?;
    ensure!(http_status(&error) == Some(404), "price status");
    server.client.observe_protocol(&mut stats);
    ensure!(stats.requested == HttpMode::Http1, "lost requested mode");
    ensure!(stats.pricing.failures["timeout"] == 2, "lost failures");
    let observed = Some(HttpMode::Http1);
    ensure!(stats.pricing.protocol == observed, "lost GET");
    ensure!(stats.config.protocol == observed, "lost config");
    ensure!(stats.board.protocol.is_none(), "invented board response");
    ensure!(stats.publish.protocol.is_none(), "invented POST response");
    Ok(())
}

#[tokio::test]
async fn forced_http11_rejects_http10_without_reporting_a_false_version() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}", listener.local_addr()?);
    let client = Client::local(&base, HttpMode::Http1)?;
    let price = json!({"epoch":EPOCH,"bits":23,"kib":512});
    let reply = format!("HTTP/1.0 200 OK\r\n\r\n{price}");
    let (outcome, sent) = tokio::join!(client.challenge(PIXEL), wire_response(listener, &reply));
    sent?;
    let error = outcome.err().context("accepted HTTP/1.0")?;
    let mut stats = TransportStats::default();
    client.observe_protocol(&mut stats);
    ensure!(stats.pricing.protocol.is_none(), "misreported HTTP/1.0");
    let kind = failure_kind(&error);
    ensure!(kind == "protocol negotiation", "wrong category: {kind}");
    Ok(())
}

async fn loopback_pair() -> Result<(TcpListener, Client)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}", listener.local_addr()?);
    let client = Client::local(&base, HttpMode::Auto)?;
    Ok((listener, client))
}

#[tokio::test]
async fn get_transport_errors_do_not_expose_coordinates() -> Result<()> {
    let (listener, client) = loopback_pair().await?;
    let disconnect = async {
        let (socket, _) = listener.accept().await?;
        drop(socket);
        Ok::<_, anyhow::Error>(())
    };
    let (result, closed) = tokio::join!(client.challenge(PIXEL), disconnect);
    closed?;
    let error = result.err().context("accepted missing response")?;
    ensure!(http_status(&error).is_none(), "transport error has status");
    ensure!(
        matches!(transport_failure(&error), Some("reset" | "read")),
        "unrecognized disconnect"
    );
    ensure!(
        !format!("{error:#}").contains("x=10"),
        "transport leaked query"
    );
    Ok(())
}

#[test]
fn transport_categories_ignore_private_context_and_messages() -> Result<()> {
    use std::io::{Error, ErrorKind};
    for (kind, expected) in [
        (ErrorKind::TimedOut, Some("timeout")),
        (ErrorKind::ConnectionRefused, Some("connect")),
        (ErrorKind::ConnectionReset, Some("reset")),
        (ErrorKind::BrokenPipe, Some("reset")),
        (ErrorKind::UnexpectedEof, Some("read")),
        (ErrorKind::AddrNotAvailable, Some("resource")),
        (ErrorKind::InvalidData, None),
        (ErrorKind::PermissionDenied, None),
    ] {
        let cause = Error::new(kind, "connection reset: https://user:private@localhost/");
        let error = anyhow::Error::new(cause).context("timeout ?token=private");
        ensure!(transport_failure(&error) == expected, "wrong class: {kind}");
        let label = expected.unwrap_or("other");
        ensure!(failure_kind(&error) == label, "wrong category: {kind}");
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn transport_recognizes_socket_resource_exhaustion() -> Result<()> {
    use rustix::io::Errno;
    use std::io::Error;
    for code in [
        Errno::MFILE,
        Errno::NFILE,
        Errno::NOBUFS,
        Errno::ADDRNOTAVAIL,
    ] {
        let error = anyhow::Error::new(Error::from(code)).context("socket");
        ensure!(
            transport_failure(&error) == Some("resource"),
            "missed {code}"
        );
    }
    Ok(())
}

async fn partial_response(listener: TcpListener, status: u16, length: usize) -> Result<()> {
    let reply = format!("HTTP/1.1 {status} Test\r\nContent-Length: {length}\r\n\r\n{{");
    wire_response(listener, &reply).await
}

async fn wire_response(listener: TcpListener, reply: &str) -> Result<()> {
    use tokio::io::{
        AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader, copy, sink,
    };
    let (socket, _) = listener.accept().await?;
    let mut reader = BufReader::new(socket);
    let mut line = String::new();
    let mut size = 0;
    while reader.read_line(&mut line).await? != 0 && line != "\r\n" {
        if let Some(value) = line.strip_prefix("content-length:") {
            size = value.trim().parse()?;
        }
        line.clear();
    }
    let _copied = copy(&mut (&mut reader).take(size), &mut sink()).await?;
    reader.get_mut().write_all(reply.as_bytes()).await?;
    Ok(())
}

#[tokio::test]
async fn transport_does_not_turn_a_truncated_refusal_into_an_ambiguous_post() -> Result<()> {
    let (listener, client) = loopback_pair().await?;
    let price = Client::dry().challenge(PIXEL).await?;
    let (reply, sent) = tokio::join!(
        client.paint(PIXEL, price, VALID, "abc"),
        partial_response(listener, 400, 64),
    );
    sent?;
    ensure!(matches!(reply?, Reply::Invalid(_)), "lost 400");
    Ok(())
}

#[tokio::test]
async fn transport_distinguishes_interrupted_body_from_invalid_json() -> Result<()> {
    for (length, expected) in [(64, Some("read")), (1, None)] {
        let (listener, client) = loopback_pair().await?;
        let respond = partial_response(listener, 200, length);
        let (result, sent) = tokio::join!(client.challenge(PIXEL), respond);
        sent?;
        let error = result.err().context("accepted bad body")?.context("price");
        ensure!(transport_failure(&error) == expected, "length {length}");
        ensure!(failure_kind(&error) == expected.unwrap_or("decode"), "body");
    }
    Ok(())
}

#[tokio::test]
async fn unexpected_get_status_survives_context_without_parsing_text() -> Result<()> {
    for (path, status) in [
        ("/api/config", StatusCode::NO_CONTENT),
        ("/api/board", StatusCode::BAD_GATEWAY),
        ("/api/challenge", StatusCode::BAD_REQUEST),
    ] {
        let error = get_error(path, status).await?.context("HTTP 429");
        ensure!(
            http_status(&error) == Some(status.as_u16()) && transport_failure(&error).is_none(),
            "lost status for {path}"
        );
        ensure!(
            !forbidden(&error) && retry_after(&error).is_none(),
            "false refusal"
        );
    }
    ensure!(
        http_status(&anyhow::anyhow!("HTTP 429")).is_none(),
        "matched untyped error"
    );
    Ok(())
}

#[tokio::test]
async fn all_get_limits_survive_context_and_optional_heat() -> Result<()> {
    for path in ["/api/config", "/api/board", "/api/heat", "/api/challenge"] {
        let error = get_error(path, StatusCode::TOO_MANY_REQUESTS).await?;
        ensure!(!forbidden(&error), "throttling is not permanent");
        ensure!(transport_failure(&error).is_none(), "retried 429");
        ensure!(http_status(&error) == Some(429), "lost 429 for {path}");
        ensure!(
            retry_after(&error) == Some(Duration::from_secs(123)),
            "lost limit for {path}"
        );
    }
    ensure!(
        retry_after(&anyhow::anyhow!("HTTP 429")).is_none(),
        "matched untyped error"
    );
    Ok(())
}

#[tokio::test]
async fn forbidden_gets_are_not_transient_even_for_heat() -> Result<()> {
    for path in ["/api/config", "/api/board", "/api/heat", "/api/challenge"] {
        let error = get_error(path, StatusCode::FORBIDDEN).await?;
        ensure!(forbidden(&error), "lost 403 for {path}");
        ensure!(transport_failure(&error).is_none(), "retried prohibition");
        ensure!(http_status(&error) == Some(403), "misclassified {path}");
        ensure!(
            retry_after(&error).is_none(),
            "403 with Retry-After was treated as temporary"
        );
        ensure!(format!("{error:#}").contains("board closed"), "lost reason");
    }
    ensure!(
        !forbidden(&anyhow::anyhow!("HTTP 403")),
        "string classification"
    );
    Ok(())
}

#[tokio::test]
async fn in_pass_refresh_reads_rgb_without_waiting_for_placement_heat() -> Result<()> {
    use std::future::pending;
    let app = board_fixture(vec![9; 6]).route("/api/heat", get(pending::<StatusCode>));
    let server = Server::start(Some(app)).await?;
    let plan = server.client.refresh().await?;
    ensure!(plan.size() == (2, 1), "validated dimensions");
    let board = timeout(DEADLINE, plan.read()).await??;
    ensure!(board.rgb == [[9; 3]; 2] && board.heat.is_none(), "RGB only");
    Ok(())
}

#[tokio::test]
async fn refresh_surfaces_a_board_limit_before_any_other_fetch() -> Result<()> {
    let app = denied("/api/board", StatusCode::TOO_MANY_REQUESTS);
    let server = Server::start(Some(app)).await?;
    let plan = server.client.refresh().await?;
    let error = plan.read().await.err().context("ignored 429")?;
    ensure!(retry_after(&error) == Some(Duration::from_secs(123)));
    Ok(())
}

#[tokio::test]
async fn forbidden_overrides_concurrent_rate_limit() -> Result<()> {
    for (board, heat) in [
        (StatusCode::FORBIDDEN, StatusCode::TOO_MANY_REQUESTS),
        (StatusCode::TOO_MANY_REQUESTS, StatusCode::FORBIDDEN),
    ] {
        let app = config(2, 1)
            .route("/api/board", get(async move || board))
            .route("/api/heat", get(async move || heat));
        let server = Server::start(Some(app)).await?;
        let error = server
            .client
            .snapshot()
            .await
            .err()
            .context("accepted closed board")?;
        ensure!(forbidden(&error), "403 became transient");
    }
    Ok(())
}

#[tokio::test]
async fn restored_pixels_survive_first_subscription_refresh() -> Result<()> {
    let client = Client::dry();
    let (_, mut board) = client.snapshot().await?;
    let index = board.index(PIXEL.x, PIXEL.y).context("missing dry pixel")?;
    *board.rgb.get_mut(index).context("missing RGB")? = PIXEL.rgb;
    client.restore_dry(&board).await?;
    let mut stream = client.clone().listen();
    let ready = timeout(DEADLINE, stream.recv()).await?;
    ensure!(ready == Some(Update::Connected), "missing handshake");
    ensure!(
        client.snapshot().await?.1.matches(PIXEL),
        "refresh removed restored paint"
    );
    drop(stream);
    ensure!(
        client.restore_dry(&board).await.is_err(),
        "restore after subscription"
    );
    Ok(())
}

#[tokio::test]
async fn dry_work_does_not_report_network_responses() -> Result<()> {
    let client = Client::dry();
    let _snapshot = client.snapshot().await?;
    let price = client.challenge(PIXEL).await?;
    let _receipt = client.paint(PIXEL, price, VALID, "abc").await?;
    let mut stats = TransportStats::default();
    client.observe_protocol(&mut stats);
    for channel in [stats.config, stats.board, stats.pricing, stats.publish] {
        ensure!(channel.protocol.is_none(), "dry run invented a response");
    }
    Ok(())
}

#[tokio::test]
async fn restore_refuses_network_clients_and_wrong_board_shape() -> Result<()> {
    let client = Client::dry();
    let (_, mut board) = client.snapshot().await?;
    for remote in [
        Client::live(HttpMode::Auto)?,
        Client::local("http://127.0.0.1:1", HttpMode::Auto)?,
    ] {
        ensure!(
            remote.restore_dry(&board).await.is_err(),
            "restored remote target"
        );
    }
    board.width = 512;
    ensure!(
        client.restore_dry(&board).await.is_err(),
        "mismatched dimensions"
    );
    board.width = 1024;
    let _last = board.rgb.pop();
    ensure!(client.restore_dry(&board).await.is_err(), "truncated RGB");
    Ok(())
}
