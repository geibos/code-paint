export RUSTFLAGS := $(RUSTFLAGS) -C target-cpu=native

.PHONY: bench cpu metal
bench: gpu
	cargo run --locked --release --bin cpu-bench
	cargo run --locked --release --bin metal-bench

cpu:
	cargo run --locked --release --bin cpu-bench

metal: gpu
	cargo run --locked --release --bin metal-bench

gpu: bench.swift
	xcrun swiftc -O bench.swift -o gpu
