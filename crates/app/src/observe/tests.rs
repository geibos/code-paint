use super::{Archive, Call, Recorder, Sample, routes};
use anyhow::{Context as _, Result, ensure};
use engine::{HttpOutcome, Operation, RequestTiming};
use model::{Node, Preview, Snapshot};
use serde_json::Value;
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpStream},
    sync::watch,
    time::timeout,
};

async fn query(method: &str, path: &str, host: &str, state: Arc<Archive>) -> Result<String> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mut stream = TcpStream::connect(listener.local_addr()?).await?;
    let (peer, _) = listener.accept().await?;
    let read = async {
        let request =
            format!("{method} {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");
        stream.write_all(request.as_bytes()).await?;
        let mut text = String::new();
        let _ = stream.read_to_string(&mut text).await?;
        Ok::<_, anyhow::Error>(text)
    };
    let (response, ()) = timeout(Duration::from_secs(2), async {
        tokio::join!(read, super::respond(peer, routes(state)))
    })
    .await?;
    response
}

async fn json(path: &str, state: Arc<Archive>) -> Result<Value> {
    let response = query("GET", path, "127.0.0.1:19867", state).await?;
    ensure!(
        response.starts_with("HTTP/1.1 200"),
        "unexpected response: {response}"
    );
    let (_, body) = response.split_once("\r\n\r\n").context("missing body")?;
    Ok(serde_json::from_str(body)?)
}

fn archive(view: Snapshot) -> Arc<Archive> {
    let (_send, screen) = watch::channel(view);
    Arc::new(Archive::new(screen))
}

#[tokio::test]
async fn snapshot_excludes_local_paths_and_hardware_identifier() -> Result<()> {
    let mut preview = Preview::default();
    preview.request.path = "/private/location/art.png".into();
    let mut node = Node::default();
    node.profile.fingerprint = "hardware-private-id".into();
    let state = archive(Snapshot {
        preview: Some(Arc::new(preview)),
        nodes: vec![node],
        accepted: 43,
        ..Snapshot::default()
    });
    let response = json("/v1/snapshot", state).await?;
    let text = response.to_string();
    ensure!(!text.contains("private"), "private details leaked");
    ensure!(
        response["accepted"] == 43 && text.contains("art.png"),
        "lost visible data"
    );
    Ok(())
}

#[tokio::test]
async fn changing_to_a_worker_closes_the_listener() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let view = Snapshot {
        coordinator: true,
        ..Snapshot::default()
    };
    let (send, screen) = watch::channel(view);
    let serving = tokio::spawn(super::serve(listener, Arc::new(Archive::new(screen))));
    let _client = TcpStream::connect(address).await?;
    send.send_modify(|state| state.coordinator = false);
    timeout(Duration::from_secs(2), serving).await??;
    ensure!(
        TcpStream::connect(address).await.is_err(),
        "listener still open"
    );
    Ok(())
}

fn bad_image() -> Snapshot {
    let board = model::Board {
        width: 1,
        height: 1,
        rgb: vec![[0; 3]],
        heat: None,
    };
    let request = model::Request {
        path: "/private/not-a-real-folder/art.png".into(),
        ..model::Request::default()
    };
    let error = paint_image::prepare(&request, &board).expect_err("missing image");
    let mut view = Snapshot::default();
    view.logs.push(format!("Placement failed: {error:#}"));
    view.status.clone_from(&view.logs[0]);
    view
}

#[tokio::test]
async fn failed_image_read_hides_directories_in_both_feeds() -> Result<()> {
    let state = archive(bad_image());
    for path in ["/v1/snapshot", "/v1/logs"] {
        let text = json(path, Arc::clone(&state)).await?.to_string();
        ensure!(
            !text.contains("private") && text.contains("art.png"),
            "{text}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn rejects_writes_foreign_hosts_and_oversized_history() -> Result<()> {
    let state = archive(Snapshot::default());
    for (method, path, host, status) in [
        ("POST", "/v1/snapshot", "localhost", 405),
        ("GET", "/v1/logs", "remote.example", 403),
        (
            "GET",
            "/v1/logs",
            "localhost\r\nOrigin: https://foreign.example",
            403,
        ),
        ("GET", "/v1/history?limit=601", "localhost", 400),
        ("GET", "/v1/requests?limit=0", "localhost", 400),
    ] {
        let reply = query(method, path, host, Arc::clone(&state)).await?;
        ensure!(reply.starts_with(&format!("HTTP/1.1 {status}")), "{reply}");
    }
    Ok(())
}

#[tokio::test]
async fn history_has_bounded_ordered_tail_and_sync_state() -> Result<()> {
    let state = archive(Snapshot::default());
    for count in 0..605 {
        let view = Snapshot {
            on_board: count,
            synced: true,
            ..Snapshot::default()
        };
        state.add(Sample::capture(&view)).await;
    }
    let tail = json("/v1/history?limit=2", Arc::clone(&state)).await?;
    ensure!(
        tail[0]["on_board"] == 603 && tail[1]["on_board"] == 604,
        "wrong order"
    );
    ensure!(tail[0]["synced"] == true, "lost sync marker");
    let full = json("/v1/history?limit=600", state).await?;
    ensure!(full[0]["on_board"] == 5, "expired sample retained");
    Ok(())
}

fn record_calls(record: &Recorder) {
    let timing = RequestTiming {
        start: Duration::ZERO,
        service: Duration::from_millis(250),
        delivery: Duration::ZERO,
    };
    for (operation, outcome, cause) in [
        (Operation::Publish, HttpOutcome::Status(409), None),
        (Operation::Pricing, HttpOutcome::Failed, Some("timeout")),
        (Operation::Board, HttpOutcome::Success, None),
    ] {
        record.push(13, Call::new(operation, timing, outcome, cause));
    }
}

#[tokio::test]
async fn sustained_success_does_not_evict_diagnostics_of_a_prior_outage() -> Result<()> {
    let state = archive(Snapshot::default());
    record_calls(&state.recorder);
    let timing = RequestTiming {
        start: Duration::ZERO,
        service: Duration::ZERO,
        delivery: Duration::ZERO,
    };
    let success = Call::new(Operation::Pricing, timing, HttpOutcome::Success, None);
    for _ in 0..super::requests::CAPACITY {
        state.recorder.push(14, success);
    }
    let recent = json("/v1/requests?limit=1", Arc::clone(&state)).await?;
    ensure!(recent["requests"][0]["generation"] == 14, "stale success");
    let failed = json("/v1/requests?problems=true&limit=1", state).await?;
    ensure!(
        failed["requests"][0]["failure"] == "timeout",
        "evicted error"
    );
    ensure!(failed["requests"][0]["generation"] == 13, "mixed passes");
    Ok(())
}

#[tokio::test]
async fn request_history_preserves_http_status_and_filters_successes() -> Result<()> {
    let state = archive(Snapshot::default());
    record_calls(&state.recorder);
    let resp = json("/v1/requests?problems=true", state).await?;
    ensure!(
        resp["dropped"] == 0 && resp["requests"].as_array().context("requests")?.len() == 2,
        "incorrect filtering"
    );
    ensure!(
        resp["requests"][0]["status"] == 409 && resp["requests"][0]["service_ms"] == 250.0,
        "status or duration missing"
    );
    ensure!(resp["requests"][1]["failure"] == "timeout", "lost reason");
    Ok(())
}
