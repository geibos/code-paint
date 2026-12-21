#[path = "scenario.rs"]
mod scenario;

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
