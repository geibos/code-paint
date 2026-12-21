set positional-arguments

default:
    @just --list

build:
    cargo build --locked --release -p code-paint

run *options:
    cargo run --locked --release -p code-paint -- "$@"

coordinator *options:
    cargo run --locked --release -p code-paint -- --coordinator "$@"

bench *options:
    cargo run --locked --release -p code-paint -- --benchmark "$@"

bench-worker *options:
    cargo run --locked --release -p code-paint -- --bench-worker "$@"

simulator *options:
    cargo run --locked --release -p code-paint -- --simulator "$@"

check: lint-preset
    cargo fmt --all --check
    cargo clippy --locked --workspace --all-targets -- -D warnings

lint-preset:
    cargo easy-peasy --diff

test:
    cargo test --locked --workspace

release: build
    mkdir -p dist
    cp "${CARGO_TARGET_DIR:-target}/release/code-paint" dist/code-paint
