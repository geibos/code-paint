use super::{Client, Reply, Update, forbidden, retry_after, serve, simulator};
use anyhow::{Context as _, Result, ensure};
use axum::{
    Json, Router,
    extract::{
        Query,
        ws::{Message, WebSocketUpgrade},
    },
    http::{StatusCode, header},
    response::{IntoResponse as _, Response},
    routing::{get, post},
};
use core::{future::ready, time::Duration};
use futures_util::StreamExt as _;
use model::{Challenge, Pixel};
use reqwest::redirect::Policy;
use serde_json::{Value, json};
use std::collections::HashMap;
use tokio::{
    net::TcpListener,
    task::JoinHandle,
    time::{advance, pause, timeout},
};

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
    ensure!(reply == Reply::Conflict, "old epoch was extended past 120s");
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
        ensure!(Client::local(url).is_err(), "accepted {url}");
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
        ensure!(replay == Reply::Conflict, "reused proof");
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
        let client = Client::local(&base)?;
        let task = tokio::spawn(async move {
            if let Some(app) = router {
                axum::serve(listener, app).await?;
                Ok(())
            } else {
                simulator::run(listener).await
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
        ensure!(
            server.client.snapshot().await.is_err(),
            "invalid RGB length"
        );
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
        matches!(rejected, Err(error) if error.to_string().contains("pixel limit")),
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
        ensure!(
            server.client.challenge(PIXEL).await.is_err(),
            "invalid price or epoch"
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
    ensure!(response.is_err(), "redirect followed");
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
    let columns = 0..u16::try_from(simulator::MAX_CONNECTIONS)?;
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
async fn simulator_reports_non_success_without_writes() -> Result<()> {
    let server = Server::start(None).await?;
    let client = &server.client;
    let price = client.challenge(PIXEL).await?;
    ensure_bad_work_rejected(client, price).await?;
    for (code, expected) in [
        (403, Reply::Closed("Canvas is closed".into())),
        (409, Reply::Conflict),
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
    ensure!(
        write.is_err(),
        "ambiguous response treated as success or retried"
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
    ensure!(reply == Reply::Conflict, "expired proof accepted");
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
            (Reply::Accepted, Reply::Conflict) | (Reply::Conflict, Reply::Accepted)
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
    ensure!(reply == Reply::Conflict, "older epoch accepted");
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
async fn all_get_limits_survive_context_and_optional_heat() -> Result<()> {
    for path in ["/api/config", "/api/board", "/api/heat", "/api/challenge"] {
        let error = get_error(path, StatusCode::TOO_MANY_REQUESTS).await?;
        ensure!(!forbidden(&error), "throttling is not permanent");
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
async fn restore_refuses_network_clients_and_wrong_board_shape() -> Result<()> {
    let client = Client::dry();
    let (_, mut board) = client.snapshot().await?;
    for remote in [Client::live()?, Client::local("http://127.0.0.1:1")?] {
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
