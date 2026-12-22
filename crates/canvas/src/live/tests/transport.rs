use super::super::{Remote, classify, transport_failure};
use crate::{Attempt, Reply, failure_kind, orderly_shutdown};
use anyhow::{Context as _, Result, bail, ensure};
use axum::{
    body::Body,
    http::{Method, Response},
};
use core::{convert::Infallible, future::pending, iter::repeat_with, time::Duration};
use futures_util::future::try_join_all;
use h2::{Reason, RecvStream, server};
use hyper::{
    Request,
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use model::{HttpMode, Pixel, TransportStats};
use reqwest::{Certificate, Client};
use std::{
    io::{Error, ErrorKind},
    sync::Arc,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::Notify,
    time::timeout,
};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{ServerConfig, crypto::ring, pki_types::PrivatePkcs8KeyDer},
    server::TlsStream,
};

const PRICE: &str = r#"{"bits":8,"kib":1024,"epoch":"00000000000000000000000000000001"}"#;
const POINT: Pixel = Pixel {
    x: 3,
    y: 4,
    rgb: [0; 3],
};
const DEADLINE: Duration = Duration::from_secs(5);
const CONFIG: &str = concat!(
    r#"{"width":32,"height":32,"base_bits":8,"pow_kib":1024,"#,
    r#""ends_at":"2027-01-01T00:00:00Z","read_only":false}"#
);

struct Peer {
    listener: TcpListener,
    tls: TlsAcceptor,
}

async fn pair(protocol: &[u8], mode: HttpMode) -> Result<(Remote, Peer)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let (tls, root) = identity(addr.ip().to_string(), protocol)?;
    let builder = || Client::builder().add_root_certificate(root.clone());
    let remote = Remote::new(
        format!("https://{addr}/api"),
        format!("wss://{addr}/api/ws"),
        mode,
        builder,
    )?;
    Ok((remote, Peer { listener, tls }))
}

type Identity = (TlsAcceptor, Certificate);

fn identity(host: String, protocol: &[u8]) -> Result<Identity> {
    let key = rcgen::generate_simple_self_signed(vec![host])?;
    let root = Certificate::from_der(key.cert.der())?;
    let secret = PrivatePkcs8KeyDer::from(key.signing_key.serialize_der());
    #[expect(
        deprecated,
        reason = "Loopback peer uses the same ring provider as reqwest 0.12"
    )]
    let provider = ring::default_provider();
    let mut config = ServerConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(vec![key.cert.into()], secret.into())?;
    config.alpn_protocols.push(protocol.to_vec());
    Ok((TlsAcceptor::from(Arc::new(config)), root))
}

impl Peer {
    async fn accept(&self) -> Result<TlsStream<TcpStream>> {
        let (stream, _) = self.listener.accept().await?;
        stream.set_nodelay(true)?;
        Ok(self.tls.accept(stream).await?)
    }
}

async fn fallback(peer: Peer) -> Result<()> {
    let stream = peer.accept().await?;
    let reply = service_fn(async |request: Request<Incoming>| {
        let payload = if request.uri().path() == "/api/config" {
            CONFIG
        } else {
            PRICE
        };
        Ok::<_, Infallible>(Response::new(Body::from(payload)))
    });
    http1::Builder::new()
        .serve_connection(TokioIo::new(stream), reply)
        .await?;
    Ok(())
}

async fn paint_http11(client: Remote) -> Result<()> {
    let price = client.challenge(POINT).await?;
    ensure!(price.bits == 8 && price.kib == 1024, "bad HTTP/1.1 price");
    let receipt = client.paint(submission(price)).await?;
    ensure!(
        matches!(receipt, Reply::Accepted),
        "missing HTTP/1.1 receipt"
    );
    let mut stats = TransportStats::default();
    client.observe_protocol(&mut stats);
    ensure!(
        stats.pricing.protocol == Some(HttpMode::Http1)
            && stats.publish.protocol == Some(HttpMode::Http1),
        "wrong HTTP/1.1 response versions"
    );
    Ok(())
}

#[tokio::test]
async fn tls_with_only_http11_still_returns_a_price() -> Result<()> {
    for mode in [HttpMode::Auto, HttpMode::Http1] {
        let (client, peer) = pair(b"http/1.1", mode).await?;
        let run = async move {
            let _settings = client.settings().await?;
            paint_http11(client).await
        };
        timeout(DEADLINE, async { tokio::try_join!(run, fallback(peer)) }).await??;
    }
    Ok(())
}

type Session = server::Connection<TlsStream<TcpStream>, Bytes>;

fn quote(mut reply: server::SendResponse<Bytes>) -> Result<()> {
    let mut body = reply.send_response(Response::new(()), false)?;
    body.send_data(Bytes::from_static(PRICE.as_bytes()), true)?;
    Ok(())
}

async fn received(mut request: RecvStream, read: &Notify) -> Result<()> {
    let mut bytes = 0_usize;
    while let Some(chunk) = request.data().await {
        bytes = bytes.saturating_add(chunk?.len());
    }
    ensure!(bytes > 0, "missing POST body");
    read.notified().await;
    Ok(())
}

async fn limited_session(peer: &Peer, limit: u32) -> Result<Session> {
    Ok(server::Builder::new()
        .max_concurrent_streams(limit)
        .handshake(peer.accept().await?)
        .await?)
}

async fn reset_after_read(peer: &Peer, limit: u32, reason: Reason, read: &Notify) -> Result<()> {
    let mut session = limited_session(peer, limit).await?;
    let (post, mut reset) = session.accept().await.context("missing POST")??;
    ensure!(post.method() == Method::POST, "expected publication");
    tokio::select! {
        complete = received(post.into_body(), read) => complete?,
        _ = session.accept() => bail!("unexpected request before POST reset"),
    }
    reset.send_reset(reason);
    batches(&mut session, limit, Method::POST).await
}

fn answer(method: &Method, mut reply: server::SendResponse<Bytes>) -> Result<()> {
    if method == Method::POST {
        let _done = reply.send_response(Response::new(()), true)?;
        Ok(())
    } else {
        quote(reply)
    }
}

const QUEUED: usize = 6;

// Release each batch only when the client has filled the advertised window.
async fn batches(session: &mut Session, limit: u32, method: Method) -> Result<()> {
    let mut batch = Vec::new();
    for _ in 0..QUEUED {
        let (request, reply) = session.accept().await.context("missing queued request")??;
        ensure!(request.method() == method, "mixed HTTP/2 lanes");
        batch.push(reply);
        if batch.len() == usize::try_from(limit)? {
            while let Some(ready) = batch.pop() {
                answer(&method, ready)?;
            }
        }
    }
    ensure!(
        session.accept().await.is_none(),
        "unexpected request replay"
    );
    Ok(())
}

async fn multiplex(peer: Peer, limit: u32, reason: Reason, read: &Notify) -> Result<()> {
    serve_once(&peer, CONFIG).await?;
    let mut prices = limited_session(&peer, limit).await?;
    let (_, warmup) = prices.accept().await.context("missing initial GET")??;
    quote(warmup)?;
    let (request, sibling) = prices.accept().await.context("missing sibling GET")??;
    ensure!(request.method() == Method::GET, "POST on price connection");
    quote(sibling)?;
    tokio::try_join!(
        batches(&mut prices, limit, Method::GET),
        reset_after_read(&peer, limit, reason, read)
    )?;
    Ok(())
}

async fn sibling_get(client: &Remote, received: &Notify) -> Result<model::Challenge> {
    let price = client.challenge(POINT).await;
    received.notify_one();
    price
}

const fn submission(challenge: model::Challenge) -> Attempt<'static> {
    Attempt {
        pixel: POINT,
        challenge,
        nonce: 1,
        name: "test",
    }
}

async fn mixed_requests(client: Remote, received: &Notify) -> Result<()> {
    let _config = client.settings().await?;
    let challenge = client.challenge(POINT).await?;
    let (write, sibling) = tokio::join!(
        client.paint(submission(challenge)),
        sibling_get(&client, received)
    );
    let error = write.err().context("reset POST counted as accepted")?;
    ensure!(
        transport_failure(&error) == Some("h2 reset")
            && !orderly_shutdown(&error)
            && failure_kind(&error) == "h2 reset",
        "unclassified reset: {error:#}"
    );
    ensure!(sibling? == challenge, "reset lost sibling GET");
    burst(&client, challenge, QUEUED).await
}

#[tokio::test]
async fn negotiated_stream_limit_preserves_gets_across_a_post_reset() -> Result<()> {
    for (mode, limit, reason) in [
        (HttpMode::Auto, 2, Reason::CANCEL),
        (HttpMode::Auto, 3, Reason::NO_ERROR),
        (HttpMode::Http2, 2, Reason::NO_ERROR),
    ] {
        let (client, peer) = pair(b"h2", mode).await?;
        let read = Notify::new();
        timeout(DEADLINE, async {
            tokio::try_join!(
                mixed_requests(client, &read),
                multiplex(peer, limit, reason, &read)
            )
        })
        .await??;
    }
    Ok(())
}

async fn stall_board(peer: Peer, stalled: &Notify) -> Result<()> {
    let mut board = server::handshake(peer.accept().await?).await?;
    let (request, mut reply) = board.accept().await.context("no board request")??;
    ensure!(request.uri().path() == "/api/board", "expected RGB first");
    let _unfinished = reply.send_response(Response::new(()), false)?;
    // Do not drive the entire board connection, not merely its RGB stream.
    stalled.notify_one();
    let mut work = server::handshake(peer.accept().await?).await?;
    let (_, price) = work.accept().await.context("blocked price")??;
    quote(price)?;
    let (post, mut receipt) = work.accept().await.context("blocked publication")??;
    ensure!(post.method() == "POST", "expected publication");
    let _end = receipt.send_response(Response::new(()), true)?;
    let _extra = work
        .accept()
        .await
        .context("work connection closed before receipt")??;
    bail!("unexpected request after POST")
}

async fn paint_during_stall(client: &Remote, stalled: &Notify) -> Result<()> {
    let mut colors = [[0; 3]];
    let foreground = async {
        stalled.notified().await;
        let challenge = client.challenge(POINT).await?;
        ensure!(
            matches!(client.paint(submission(challenge)).await?, Reply::Accepted),
            "lost POST"
        );
        Ok(())
    };
    tokio::select! {
        _ = client.read_colors(&mut colors) => bail!("RGB ended before publication"),
        outcome = foreground => outcome,
    }
}

#[tokio::test]
async fn stalled_rgb_connection_does_not_block_pricing_or_publication() -> Result<()> {
    let (client, peer) = pair(b"h2", HttpMode::Auto).await?;
    let stalled = Notify::new();
    timeout(DEADLINE, async {
        tokio::select! {
            outcome = paint_during_stall(&client, &stalled) => outcome,
            failure = stall_board(peer, &stalled) => failure,
        }
    })
    .await?
}

// Drain a real HTTP/2 connection before releasing the next wave of callers.
async fn serve_once(peer: &Peer, payload: &'static str) -> Result<()> {
    let mut session = server::handshake(peer.accept().await?).await?;
    let (_, mut reply) = session.accept().await.context("missing request")??;
    let mut stream = reply.send_response(Response::new(()), false)?;
    stream.send_data(Bytes::from_static(payload.as_bytes()), true)?;
    session.graceful_shutdown();
    // The peer may close after the first GOAWAY, before our final frame.
    match session.accept().await {
        None => Ok(()),
        Some(Ok(_)) => bail!("unexpected stream during drain"),
        Some(Err(error)) => match error.get_io().map(Error::kind) {
            Some(ErrorKind::BrokenPipe | ErrorKind::ConnectionReset) => Ok(()),
            Some(_) | None => Err(error.into()),
        },
    }
}

fn switch_to_http11(peer: &mut Peer) {
    let mut config = peer.tls.config().as_ref().clone();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    peer.tls = TlsAcceptor::from(Arc::new(config));
}

#[tokio::test]
async fn rejected_config_cannot_select_http2() -> Result<()> {
    let (client, mut peer) = pair(b"h2", HttpMode::Auto).await?;
    timeout(DEADLINE, async {
        let (settings, served) = tokio::join!(client.settings(), serve_once(&peer, "{}"));
        served?;
        let error = settings.err().context("accepted invalid config")?;
        ensure!(failure_kind(&error) == "decode", "wrong config failure");
        let mut stats = TransportStats::default();
        client.observe_protocol(&mut stats);
        ensure!(stats.config.protocol == Some(HttpMode::Http2), "lost h2");
        ensure!(stats.pricing.protocol.is_none(), "invented price version");
        switch_to_http11(&mut peer);
        tokio::try_join!(paint_http11(client), fallback(peer))
    })
    .await??;
    Ok(())
}

async fn negotiate(client: &Remote, peer: &Peer) -> Result<model::Challenge> {
    let _config = tokio::try_join!(client.settings(), serve_once(peer, CONFIG))?;
    let (price, ()) = tokio::try_join!(client.challenge(POINT), serve_once(peer, PRICE))?;
    Ok(price)
}

async fn refused<Output>(peer: &Peer, request: impl Future<Output = Result<Output>>) -> Result<()> {
    let (result, tls) = tokio::join!(request, peer.accept());
    let error = result.err().context("refused request succeeded")?;
    ensure!(
        tls.is_err() && transport_failure(&error) == Some("protocol negotiation"),
        "expected ALPN refusal: {error:#}"
    );
    Ok(())
}

#[tokio::test]
async fn forced_config_rejects_the_opposite_protocol() -> Result<()> {
    for (mode, protocol) in [
        (HttpMode::Http1, b"h2".as_slice()),
        (HttpMode::Http2, b"http/1.1".as_slice()),
    ] {
        let (client, peer) = pair(protocol, mode).await?;
        timeout(DEADLINE, refused(&peer, client.settings())).await??;
        let mut stats = TransportStats::default();
        client.observe_protocol(&mut stats);
        ensure!(stats.config.protocol.is_none(), "invented a response");
    }
    Ok(())
}

#[tokio::test]
async fn forced_http2_never_downgrades_after_lane_refusal() -> Result<()> {
    let (client, mut peer) = pair(b"h2", HttpMode::Http2).await?;
    timeout(DEADLINE, async {
        let price = negotiate(&client, &peer).await?;
        switch_to_http11(&mut peer);
        refused(&peer, client.paint(submission(price))).await?;
        refused(&peer, client.challenge(POINT)).await?;
        refused(&peer, client.read_colors(&mut [[0; 3]])).await?;
        let mut stats = TransportStats::default();
        client.observe_protocol(&mut stats);
        ensure!(stats.pricing.protocol == Some(HttpMode::Http2), "lost h2");
        ensure!(stats.publish.protocol.is_none(), "invented POST response");
        ensure!(stats.board.protocol.is_none(), "invented RGB response");
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn heat_is_not_an_rgb_observation() -> Result<()> {
    let (client, peer) = pair(b"h2", HttpMode::Http2).await?;
    timeout(DEADLINE, async {
        let _heat = tokio::try_join!(client.heat(1, 8), serve_once(&peer, "\0"))?;
        let mut stats = TransportStats::default();
        client.observe_protocol(&mut stats);
        ensure!(stats.board.protocol.is_none(), "heat counted as RGB");
        let mut rgb = [[0; 3]];
        tokio::try_join!(client.read_colors(&mut rgb), serve_once(&peer, "rgb"))?;
        client.observe_protocol(&mut stats);
        ensure!(stats.board.protocol == Some(HttpMode::Http2), "lost RGB");
        Ok(())
    })
    .await?
}

async fn refuse_lane(method: Method) -> Result<()> {
    let (client, mut peer) = pair(b"h2", HttpMode::Auto).await?;
    let price = negotiate(&client, &peer).await?;
    switch_to_http11(&mut peer);
    if method == Method::POST {
        refused(&peer, client.paint(submission(price))).await?;
    } else {
        refused(&peer, client.challenge(POINT)).await?;
    }
    tokio::try_join!(paint_http11(client), fallback(peer))?;
    Ok(())
}

#[tokio::test]
async fn alpn_refusal_on_either_lane_reopens_negotiation_without_replay() -> Result<()> {
    for method in [Method::POST, Method::GET] {
        timeout(DEADLINE, refuse_lane(method)).await??;
    }
    Ok(())
}

// Stop polling the entire first connection before even starting the other request.
// cancel-safe: yes; the peer and both test requests are discarded together.
async fn while_stalled<Output>(
    peer: &Peer,
    blocked: impl Future,
    active: impl Future<Output = Result<Output>>,
) -> Result<Output> {
    let progress = async {
        let mut stalled = server::handshake(peer.accept().await?).await?;
        let _held = stalled
            .accept()
            .await
            .context("missing stalled request")??;
        let (result, ()) = tokio::try_join!(active, serve_once(peer, PRICE))?;
        Ok(result)
    };
    tokio::select! {
        _ = blocked => bail!("stalled connection completed first"),
        result = progress => result,
    }
}

#[tokio::test]
async fn stalled_price_connection_does_not_block_publication() -> Result<()> {
    let (client, peer) = pair(b"h2", HttpMode::Auto).await?;
    timeout(DEADLINE, async {
        let price = negotiate(&client, &peer).await?;
        let get = client.challenge(POINT);
        let post = client.paint(submission(price));
        let receipt = while_stalled(&peer, get, post).await?;
        ensure!(matches!(receipt, Reply::Accepted), "lost POST");
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn stalled_publication_connection_does_not_block_prices() -> Result<()> {
    let (client, peer) = pair(b"h2", HttpMode::Auto).await?;
    timeout(DEADLINE, async {
        let price = negotiate(&client, &peer).await?;
        let get = client.challenge(POINT);
        let post = client.paint(submission(price));
        let quote = while_stalled(&peer, post, get).await?;
        ensure!(quote == price, "lost GET");
        Ok(())
    })
    .await?
}

const PAIRS: usize = 32;

async fn serve_burst(peer: &Peer) -> Result<()> {
    let mut session = server::handshake(peer.accept().await?).await?;
    let mut lane = None;
    for _ in 0..PAIRS {
        let (request, reply) = session.accept().await.context("missing stream")??;
        let method = lane.get_or_insert_with(|| request.method().clone());
        ensure!(request.method() == *method, "mixed HTTP/2 lanes");
        answer(method, reply)?;
    }
    let _extra = session
        .accept()
        .await
        .context("disconnected during burst")??;
    bail!("unexpected extra stream")
}

async fn burst(client: &Remote, price: model::Challenge, pairs: usize) -> Result<()> {
    let calls = repeat_with(async || {
        let (quote, write) =
            tokio::try_join!(client.challenge(POINT), client.paint(submission(price)),)?;
        ensure!(
            quote == price && matches!(write, Reply::Accepted),
            "lost response"
        );
        Ok::<_, anyhow::Error>(())
    });
    let _completed = try_join_all(calls.take(pairs)).await?;
    Ok(())
}

async fn reconnect(client: &Remote, peer: &Peer) -> Result<()> {
    let price = negotiate(client, peer).await?;
    let (receipt, ()) = tokio::try_join!(client.paint(submission(price)), serve_once(peer, ""))?;
    ensure!(matches!(receipt, Reply::Accepted), "lost initial POST");
    tokio::select! {
        outcome = burst(client, price, PAIRS) => outcome,
        failure = serve_burst(peer) => failure,
        failure = serve_burst(peer) => failure,
    }
}

#[tokio::test]
async fn one_handshake_per_lane_for_concurrent_requests_after_goaway() -> Result<()> {
    let (client, peer) = pair(b"h2", HttpMode::Auto).await?;
    timeout(DEADLINE, reconnect(&client, &peer)).await??;
    // Only one socket per lane was accepted. Excess dials are queued here.
    let listener = peer.listener.into_std()?;
    let mut extra = 0_usize;
    loop {
        match listener.accept() {
            Ok(_) => extra = extra.saturating_add(1),
            Err(error) if error.kind() == ErrorKind::WouldBlock => break,
            Err(error) => return Err(error.into()),
        }
    }
    ensure!(extra == 0, "{extra} redundant connections");
    Ok(())
}

async fn goaway(peer: &Peer, reason: Reason) -> Result<Session> {
    let mut session = server::handshake(peer.accept().await?).await?;
    // Do not accept the request: GOAWAY must exclude the in-flight stream.
    session.abrupt_shutdown(reason);
    let _closed = session.accept().await;
    // Keep the read half alive until the client sees GOAWAY. Dropping a socket
    // with the POST still unread can reset TCP before the frame is delivered.
    Ok(session)
}

/// cancel-safe: yes; the peer and request are local to this test.
async fn excluded_post(reason: Reason) -> Result<anyhow::Error> {
    let (client, peer) = pair(b"h2", HttpMode::Auto).await?;
    let price = negotiate(&client, &peer).await.context("price setup")?;
    let post = client.paint(submission(price));
    let (result, sent) = tokio::join!(post, goaway(&peer, reason));
    let _connection = sent.context("send GOAWAY")?;
    result.err().context("accepted excluded POST")
}

#[tokio::test]
async fn only_goaway_with_no_error_is_orderly() -> Result<()> {
    for (reason, orderly) in [
        (Reason::NO_ERROR, true),
        (Reason::INTERNAL_ERROR, false),
        (Reason::CANCEL, false),
    ] {
        let cause = timeout(DEADLINE, excluded_post(reason)).await??;
        let error = cause.context("paint");
        ensure!(transport_failure(&error) == Some("h2 goaway"), "{error:#}");
        ensure!(orderly_shutdown(&error) == orderly, "{error:#}");
        let label = if orderly { "goaway" } else { "h2 goaway" };
        ensure!(failure_kind(&error) == label, "wrong GOAWAY category");
    }
    let bare = anyhow::Error::new(h2::Error::from(Reason::NO_ERROR));
    ensure!(!orderly_shutdown(&bare), "missing GOAWAY frame");
    Ok(())
}

async fn incomplete(peer: Peer) -> Result<reqwest::Response> {
    let mut session = server::handshake(peer.accept().await?).await?;
    let (_, mut reply) = session.accept().await.context("missing POST")??;
    let _unfinished = reply.send_response(Response::new(()), false)?;
    let _next = session.accept().await;
    bail!("expected the client to stop the peer after receiving headers")
}

#[tokio::test]
async fn connection_loss_after_http2_headers_is_a_transport_failure() -> Result<()> {
    let (client, peer) = pair(b"h2", HttpMode::Auto).await?;
    let request = client.http.post(format!("{}/paint", client.api));
    // Dropping the server future closes TLS between the headers and END_STREAM.
    let headers = timeout(DEADLINE, async {
        tokio::select! {
            response = request.send() => response.map_err(Into::into),
            failure = incomplete(peer) => failure,
        }
    })
    .await??;
    let error = timeout(DEADLINE, classify(headers, pending()))
        .await?
        .err()
        .context("accepted truncated body")?;
    ensure!(
        transport_failure(&error).is_some() && !orderly_shutdown(&error),
        "misclassified loss: {error:#}"
    );
    Ok(())
}
