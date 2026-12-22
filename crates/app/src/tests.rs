use super::Options;
use clap::Parser as _;

#[test]
fn dry_cannot_be_downgraded_to_live() {
    assert!(
        Options::try_parse_from(["code-paint", "--dry-run", "--yes"]).is_err(),
        "simulation cannot preauthorize publication"
    );
    assert!(
        Options::try_parse_from([
            "code-paint",
            "--dry-run",
            "--local",
            "http://127.0.0.1:8080"
        ])
        .is_err(),
        "dry run has no HTTP target"
    );
}

fn local_coordinator(version: &str) -> Options {
    Options::try_parse_from([
        "code-paint",
        "--coordinator",
        "--http-version",
        version,
        "--local",
        "http://127.0.0.1:7890",
        "--observe-port",
        "0",
    ])
    .expect("local coordinator")
}

#[test]
fn coordinator_selects_transport_without_changing_destination() {
    for (version, mode) in [
        ("1.1", model::HttpMode::Http1),
        ("2", model::HttpMode::Http2),
        ("auto", model::HttpMode::Auto),
    ] {
        let options = local_coordinator(version);
        assert_eq!(options.http_version, mode, "wrong protocol");
        assert_eq!(
            options.local.as_deref(),
            Some("http://127.0.0.1:7890"),
            "changed destination"
        );
        assert_eq!(options.observe_port, 0, "cannot disable observation");
    }
}

#[test]
fn observation_and_transport_controls_belong_to_coordinator() {
    for pair in [["--observe-port", "9867"], ["--http-version", "2"]] {
        assert!(
            Options::try_parse_from(["code-paint", pair[0], pair[1]]).is_err(),
            "worker accepted coordinator flag"
        );
    }
    assert!(
        Options::try_parse_from(["code-paint", "--coordinator", "--http-version", "3"]).is_err(),
        "silently downgraded HTTP/3"
    );
}

#[test]
fn author_must_follow_canvas_rules() {
    assert!(
        Options::try_parse_from(["code-paint", "--name", "ab!c"]).is_err(),
        "invalid nickname must be rejected"
    );
    assert!(
        Options::try_parse_from(["code-paint", "--name", "12345678901234567"]).is_err(),
        "nickname limited to 16 bytes"
    );
}
