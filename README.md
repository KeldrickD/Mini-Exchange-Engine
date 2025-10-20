# Mini‑ATS (Rust)

A micro-exchange engine in Rust with a compact matching engine, TCP protocol, tests, and benches.

## Run
- Server: `cargo run`
- CLI (example): `cargo run --bin cli -- buy --sym ABC --px 100 --qty 5`
- Bench: `cargo bench`

## Features
- Limit/market orders, FIFO levels (BTreeMap)
- Single-threaded matcher per book
- TCP length-prefixed bincode protocol
- Minimal WAL and snapshot helpers

## Future
- WAL replay + RocksDB, WS market data, YAML rules, tokenized settlement
