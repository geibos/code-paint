use super::super::{Remote, classify, transport_failure};
use crate::{Attempt, Reply};
use anyhow::{Context as _, Result, bail, ensure};
use axum::{body::Body, http::Response};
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
use model::Pixel;
use reqwest::{Certificate, Client};
use std::{io::ErrorKind, sync::Arc};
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

async fn pair(protocol: &[u8]) -> Result<(Remote, Peer)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let (tls, root) = identity(addr.ip().to_string(), protocol)?;
    let builder = || Client::builder().add_root_certificate(root.clone());
    let remote = Remote::new(
        format!("https://{addr}/api"),
        format!("wss://{addr}/api/ws"),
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
    Ok(())
}

#[tokio::test]
async fn tls_with_only_http11_still_returns_a_price() -> Result<()> {
    let (client, peer) = pair(b"http/1.1").await?;
    let run = async move {
        let _settings = client.settings().await?;
        paint_http11(client).await
    };
    timeout(DEADLINE, async { tokio::try_join!(run, fallback(peer)) }).await??;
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

async fn reset_after_read(session: &mut Session, read: &Notify) -> Result<()> {
    let (first, left) = session.accept().await.context("missing first stream")??;
    let (second, right) = session.accept().await.context("missing second stream")??;
    let (post, mut reset, price) = match (first.method().as_str(), second.method().as_str()) {
        ("GET", "POST") => (second, right, left),
        ("POST", "GET") => (first, left, right),
        _ => bail!("expected one GET and one POST"),
    };
    quote(price)?;
    tokio::select! {
        complete = received(post.into_body(), read) => complete?,
        _ = session.accept() => bail!("unexpected request before POST reset"),
    }
    reset.send_reset(Reason::CANCEL);
    Ok(())
}

// Release each batch only when the client has filled the advertised window.
async fn batches(session: &mut Session, limit: u32) -> Result<()> {
    let mut batch = Vec::new();
    for _ in 0..6 {
        let (request, reply) = session.accept().await.context("missing queued GET")??;
        ensure!(request.method() == "GET", "unexpected POST replay");
        batch.push(reply);
        if batch.len() == usize::try_from(limit)? {
            while let Some(ready) = batch.pop() {
                quote(ready)?;
            }
        }
    }
    ensure!(
        session.accept().await.is_none(),
        "unexpected request replay"
    );
    Ok(())
}

async fn multiplex(peer: Peer, limit: u32, read: &Notify) -> Result<()> {
    let stream = peer.accept().await?;
    let mut session = server::Builder::new()
        .max_concurrent_streams(limit)
        .handshake(stream)
        .await?;
    let (_, warmup) = session.accept().await.context("missing initial GET")??;
    quote(warmup)?;
    reset_after_read(&mut session, read).await?;
    batches(&mut session, limit).await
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
    let challenge = client.challenge(POINT).await?;
    let (write, sibling) = tokio::join!(
        client.paint(submission(challenge)),
        sibling_get(&client, received)
    );
    let error = write.err().context("reset POST counted as accepted")?;
    ensure!(
        transport_failure(&error) == Some("h2 reset"),
        "unclassified reset: {error:#}"
    );
    ensure!(sibling? == challenge, "reset lost sibling GET");
    queued_prices(&client, challenge).await
}

async fn queued_prices(client: &Remote, challenge: model::Challenge) -> Result<()> {
    let prices = try_join_all(repeat_with(|| client.challenge(POINT)).take(6)).await?;
    ensure!(prices == [challenge; 6], "lost queued streams");
    Ok(())
}

#[tokio::test]
async fn negotiated_stream_limit_preserves_gets_across_a_post_reset() -> Result<()> {
    for limit in [2, 3] {
        let (client, peer) = pair(b"h2").await?;
        let read = Notify::new();
        timeout(DEADLINE, async {
            tokio::try_join!(mixed_requests(client, &read), multiplex(peer, limit, &read))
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
    let (client, peer) = pair(b"h2").await?;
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
        Some(Err(error))
            if error
                .get_io()
                .is_some_and(|socket| socket.kind() == ErrorKind::BrokenPipe) =>
        {
            Ok(())
        }
        Some(Err(error)) => Err(error.into()),
    }
}

fn switch_to_http11(peer: &mut Peer) {
    let mut config = peer.tls.config().as_ref().clone();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    peer.tls = TlsAcceptor::from(Arc::new(config));
}

#[tokio::test]
async fn rejected_config_cannot_select_http2() -> Result<()> {
    let (client, mut peer) = pair(b"h2").await?;
    timeout(DEADLINE, async {
        let (settings, served) = tokio::join!(client.settings(), serve_once(&peer, "{}"));
        served?;
        ensure!(settings.is_err(), "accepted invalid config");
        switch_to_http11(&mut peer);
        tokio::try_join!(paint_http11(client), fallback(peer))
    })
    .await??;
    Ok(())
}

#[tokio::test]
async fn alpn_refusal_reopens_negotiation_without_replaying_the_post() -> Result<()> {
    let (client, mut peer) = pair(b"h2").await?;
    timeout(DEADLINE, async {
        let _config = tokio::try_join!(client.settings(), serve_once(&peer, CONFIG))?;
        let (price, ()) = tokio::try_join!(client.challenge(POINT), serve_once(&peer, PRICE))?;
        switch_to_http11(&mut peer);
        let (post, tls) = tokio::join!(client.paint(submission(price)), peer.accept());
        let error = post.err().context("refused POST succeeded")?;
        ensure!(
            tls.is_err() && transport_failure(&error) == Some("protocol negotiation"),
            "expected ALPN refusal: {error:#}"
        );
        tokio::try_join!(paint_http11(client), fallback(peer))
    })
    .await??;
    Ok(())
}

const PAIRS: usize = 32;

async fn serve_burst(peer: &Peer) -> Result<()> {
    let mut session = server::handshake(peer.accept().await?).await?;
    for _ in 0..(2 * PAIRS) {
        let (request, mut reply) = session.accept().await.context("missing stream")??;
        if request.method() == "POST" {
            let _done = reply.send_response(Response::new(()), true)?;
        } else {
            quote(reply)?;
        }
    }
    let _extra = session
        .accept()
        .await
        .context("disconnected during burst")??;
    bail!("unexpected extra stream")
}

async fn burst(client: &Remote, price: model::Challenge) -> Result<()> {
    let calls = repeat_with(async || {
        let (quote, write) =
            tokio::try_join!(client.challenge(POINT), client.paint(submission(price)),)?;
        ensure!(
            quote == price && matches!(write, Reply::Accepted),
            "lost response"
        );
        Ok::<_, anyhow::Error>(())
    });
    let _completed = try_join_all(calls.take(PAIRS)).await?;
    Ok(())
}

async fn reconnect(client: &Remote, peer: &Peer) -> Result<()> {
    let _settings = tokio::try_join!(client.settings(), serve_once(peer, CONFIG))?;
    let (price, ()) = tokio::try_join!(client.challenge(POINT), serve_once(peer, PRICE))?;
    tokio::select! {
        outcome = burst(client, price) => outcome,
        failure = serve_burst(peer) => failure,
    }
}

#[tokio::test]
async fn one_handshake_for_concurrent_requests_after_goaway() -> Result<()> {
    let (client, peer) = pair(b"h2").await?;
    timeout(DEADLINE, reconnect(&client, &peer)).await??;
    // Only one socket was accepted for the burst. Excess dials are queued here.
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

async fn incomplete(peer: Peer) -> Result<reqwest::Response> {
    let mut session = server::handshake(peer.accept().await?).await?;
    let (_, mut reply) = session.accept().await.context("missing POST")??;
    let _unfinished = reply.send_response(Response::new(()), false)?;
    let _next = session.accept().await;
    bail!("expected the client to stop the peer after receiving headers")
}

#[tokio::test]
async fn connection_loss_after_http2_headers_is_a_transport_failure() -> Result<()> {
    let (client, peer) = pair(b"h2").await?;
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
        transport_failure(&error).is_some(),
        "unclassified loss: {error:#}"
    );
    Ok(())
}
