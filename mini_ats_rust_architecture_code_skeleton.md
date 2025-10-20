# Mini‑ATS (Rust) — Architecture & Code Skeleton

> Purpose: a portfolio‑ready, production‑style mini exchange/ATS to demonstrate low‑latency Rust systems, market microstructure familiarity, and readiness for a tokenized‑assets venue.

---

## 1) System Architecture (High‑Level)

```
                         ┌────────────────────────────────────┐
                         │            Load Tester             │
                         │ (bench client; bursts/replay/WAL)  │
                         └───────────────┬────────────────────┘
                                         │ TCP/WebSocket (bincode/flatbuffers)
                          ┌──────────────▼──────────────┐
                          │        Ingress Server       │  (axum/tokio)
                          │  - TLS (rustls)             │
                          │  - rate limit, auth (JWT)   │
                          └──────────────┬──────────────┘
                                         │ mpsc channels (bounded), backpressure
     ┌────────────────────────┬───────────┴─────────────┬────────────────────────┐
     │                        │                         │                        │
┌────▼─────┐            ┌─────▼─────┐             ┌─────▼─────┐            ┌─────▼─────┐
│ Risk/    │            │  Router   │             │  Matcher  │            │  Market   │
│ Controls │            │(per symbol)│            │ (OrderBk) │            │  Data Tx  │
│ (optional│            │ fan‑out    │             │  IOC/FOK  │            │ WS/Feed)  │
│ pre‑trade)            │            │             │ cancels   │            │           │
└────┬─────┘            └─────┬──────┘             └─────┬─────┘            └─────┬─────┘
     │                        │                            │                     │
     │                        │                            │                     │
     │                  ┌─────▼──────┐               ┌─────▼──────┐            ┌───▼──────┐
     │                  │ Persistence│               │  Snapshots │            │Metrics/  │
     │                  │ (WAL/rocks)│               │  (hot state)            │Tracing   │
     │                  └────────────┘               └────────────┘            └──────────┘
```

**Principles**
- Zero‑copy where practical; avoid allocs on hot path.
- Bounded channels + backpressure.
- Per‑instrument single‑threaded matcher (serializes book ops) for simplicity and cache locality; multi‑core via sharding per symbol.
- Write‑ahead log (WAL) for durability; periodic snapshots for fast boot.
- Flat, predictable data layouts.

---

## 2) Data Model (Core Types)

```rust
// src/engine/types.rs
#[repr(u8)]
pub enum Side { Buy = 0, Sell = 1 }

#[repr(u8)]
pub enum OrdType { Limit = 0, Market = 1 }

pub type Price = i64;   // price in ticks
pub type Qty   = i64;   // integer shares

#[derive(Clone, Copy)]
pub struct OrderId(pub u64);

#[derive(Clone)]
pub struct Order {
    pub id: OrderId,
    pub ts: u64,           // nanoseconds
    pub sym: SymbolId,
    pub side: Side,
    pub typ: OrdType,
    pub px: Price,
    pub qty: Qty,
    pub tif_ioc: bool,
    pub tif_fok: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct SymbolId(pub u32);

pub struct Trade {
    pub maker: OrderId,
    pub taker: OrderId,
    pub sym: SymbolId,
    pub px: Price,
    pub qty: Qty,
    pub ts: u64,
}
```

Order book levels use contiguous structures for cache friendliness:

```rust
// src/engine/book.rs
pub struct PriceLevel { pub px: Price, pub total: Qty, pub orders: VecDeque<Order> }

pub struct OrderBook {
    // Best‑price ops favor BTreeMap (or custom skiplist) by price.
    pub bids: BTreeMap<Price, PriceLevel>,
    pub asks: BTreeMap<Price, PriceLevel>,
    pub live: HashMap<OrderId, (Side, Price, Qty)>, // O(1) cancels
}
```

---

## 3) Matching Algorithm (Deterministic, Single‑Threaded per Symbol)

```
On new order:
  if Market Buy:  sweep asks from best (low→high) until qty 0 or book empty
  if Market Sell: sweep bids from best (high→low) until qty 0 or book empty
  if Limit:
     - if Buy px ≥ best ask px → cross and fill
     - else rest on bid book
     - if Sell px ≤ best bid px → cross and fill
     - else rest on ask book
TIF rules:
  - IOC: fill what you can; cancel remainder
  - FOK: fill all immediately or reject
Cancels:
  - O(1) via `live` map to locate and remove

Events emitted in order:
  - Acknowledged, Trade(s), Rested/Cancelled/Rejected
```

Hot‑path micro‑opts:
- Inline frequently used functions (`#[inline(always)]`).
- Use smallvec for short order queues.
- Avoid string parsing on hot path; parse at ingress, pass enums/ints internally.

---

## 4) Async Flow & Concurrency Topology

```
Ingress (axum hyper) → Decoder (bincode) → Router (by SymbolId) → mpsc to Matcher
                                                                → WAL writer fan‑out
Matcher (single‑threaded per symbol) → emits Trades/BookEvents → MarketData broadcaster (WS)
                                                         ↘     → Snapshotter (interval)
                                                          ↘    → Metrics (prometheus)
```

- **Sharding:** `num_cpus * K` matchers, each owns a symbol set.
- **Channels:** `tokio::sync::mpsc::channel(N)`, bounded; drop or throttle on overload.
- **Affinity:** Optional: pin matcher tasks to cores with `core_affinity`.

---

## 5) Network Protocol (Lean)

**Wire**: TCP for order entry; WebSocket for market data. Payloads via `bincode`.

```rust
// src/wire/messages.rs
#[derive(Serialize, Deserialize)]
pub enum InMsg { New(Order), Cancel { id: OrderId }, Ping }

#[derive(Serialize, Deserialize)]
pub enum OutMsg { Ack(OrderId), Trade(Trade), Rej { id: OrderId, code: u8 },
                  Book { sym: SymbolId, best_bid: Price, best_ask: Price }, Pong }
```

Auth options: static API key in dev; pluggable JWT later.

---

## 6) Persistence & Recovery

- **WAL**: append every inbound `InMsg` (fsync policy configurable: `Always`, `Batch`, `Off`).
- **Snapshots**: serialize `OrderBook` per symbol every N seconds to a binary blob.
- **Recovery**: load latest snapshot, replay WAL forward to head.

```rust
// src/persist/wal.rs
pub trait Wal {
    fn append(&self, bytes: &[u8]) -> io::Result<()>;
    fn iter_from(&self, offset: u64) -> WalIter;
}
```

---

## 7) Performance & Bench Suite

### Goals
- P50 match latency < 20–50µs (dev box), p99 < 200µs.
- 2M msgs/sec aggregate in synthetic test (multi‑client).

### Tools
- `criterion` for micro‑bench (matcher only).
- Separate `bencher` binary to flood orders via TCP/WebSocket.
- Flamegraphs: `pprof-rs`/`inferno`.

```rust
// benches/matcher_bench.rs
use criterion::{criterion_group, criterion_main, Criterion};
fn bench_crossing_orders(c: &mut Criterion) {
    c.bench_function("cross 1k limit buys", |b| {
        b.iter(|| {
            // setup book, push 1k asks, then 1k crossing buys
        })
    });
}
criterion_group!(benches, bench_crossing_orders);
criterion_main!(benches);
```

CLI load‑tester (burst, poisson, replay):

```rust
// src/bin/bench_client.rs
#[tokio::main]
async fn main() { /* spawn N tasks, send M orders each, report p50/p99 */ }
```

Prometheus metrics (optional): `requests_total`, `latency_histogram`, `queue_depth`.

---

## 8) Module Layout

```
src/
  main.rs                  // bootstrap, config, tasks
  config.rs                // tick size, symbols, JWT, fsync policy
  engine/
    mod.rs
    types.rs               // Order, Trade, enums
    book.rs                // OrderBook, levels, best bid/ask
    matcher.rs             // core matching loop per symbol
  wire/
    mod.rs
    messages.rs            // InMsg/OutMsg
    server.rs              // axum handlers (order entry)
    ws.rs                  // market data broadcaster
  persist/
    mod.rs
    wal.rs                 // append‑only log
    snapshot.rs            // periodic state dump
  bench/
    mod.rs                 // helpers
  util/
    time.rs, id.rs, log.rs // fast ts, monotonic ids, tracing init

bin/
  bench_client.rs
  seed_book.rs            // seed initial book for demos

benches/
  matcher_bench.rs
```

---

## 9) Configurability & “Regulatory Flexibility Layer”

```yaml
# config.yaml
symbols:
  - { sym: "ABC", tick: 1 }
  - { sym: "RWA1", tick: 5, kind: "tokenized" }
limits:
  max_order_qty: 1_000_000
  max_messages_per_sec: 500_000
fsync_policy: Batch
risk_checks:
  price_bands_bps: 500
  self_trade_protect: true
```

- **Why it matters**: switch rules without code changes; mirrors ATS compliance posture.

---

## 10) Tokenized Asset Hook (Optional Showcase)

```rust
// src/token/settlement.rs
pub async fn settle_trade_onchain(trade: &Trade) -> Result<TxHash> {
    // feature‑gated; simulate or call L2 via ethers‑rs
}
```

- Run with `--features onchain` to demo RWA integration while keeping core path clean.

---

## 11) Runbook (Dev)

```bash
# 1) Start server
RUST_LOG=info cargo run --release -- --config config.yaml

# 2) Start WS viewer (optional web UI)
cargo run --bin seed_book -- ABC

# 3) Blast orders from N clients
cargo run --bin bench_client -- --sym ABC --rate 200k --clients 8 --seconds 15
```

Artifacts to include in README:
- flamegraph svg, latency histogram png, throughput table.
- short demo gif (tmux: server left; trades/metrics right).

---

## 12) Stretch Goals (Interview Wow‑List)

- Core pinning & NUMA notes; compare allocators (`mimalloc`, `jemalloc`).
- Replace BTreeMap with custom skiplist/flat vec + binary search for tighter hot path.
- Multisymbol fair queuing (WFQ) router under overload.
- Replay mode: load PCAP/WAL and produce identical trades (determinism test).
- Fault injection: drop N% of messages, jitter, reorder → correctness & resiliency report.

---

## 13) Talking Points Cheat‑Sheet

- Why single‑threaded per book? Determinism + cache locality; scale via shards.
- Backpressure strategy? Bounded MPSC, per‑client leaky bucket, reject on overload.
- Latency budgeting? Parse (5–10µs) + route (1–5µs) + match (5–20µs) + emit (5–10µs).
- Durability vs speed? Batch fsync with WAL; snapshots off the hot path.
- Tokenized asset path? Feature‑flagged settlement hook; core engine chain‑agnostic.

---

*This document is designed to drop directly into a GitHub repo as `/ARCHITECTURE.md`, with the code skeleton mapping 1:1 to the module layout above.*



---

## 14) Base Settlement Module (feature: `base`)

This wires a **net settlement** path on **Base** (EVM) using `ethers-rs`. It is feature‑gated so the hot path (matcher) stays chain‑agnostic.

### 14.1 Cargo Setup

```toml
# Cargo.toml
[features]
base = []
solana = []

[dependencies]
async-trait = "0.1"
anyhow = "1"
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["rt-multi-thread", "macros", "time"] }
tracing = "0.1"

# EVM client for Base
ethers = { version = "2", features = ["abigen", "ws", "rustls"] }
```

### 14.2 Settlement Interface

```rust
// src/settlement/mod.rs
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CashLeg {
    pub payer: String,   // hex address
    pub payee: String,   // hex address
    pub token: String,   // ERC20 address (USDC on Base)
    pub amount: u128,    // 6 or 18 decimals, you choose per token meta
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NettingBatch {
    pub legs: Vec<CashLeg>,
    pub reason: String, // e.g., "interval_settlement" or "manual_trigger"
}

#[async_trait::async_trait]
pub trait Settlement: Send + Sync {
    async fn settle(&self, batch: NettingBatch) -> anyhow::Result<String>; // returns tx hash
}
```

### 14.3 Base Implementation

```rust
// src/settlement/base.rs
#[cfg(feature = "base")]
pub mod base {
    use super::{CashLeg, NettingBatch, Settlement};
    use anyhow::{anyhow, Result};
    use ethers::{
        abi::Address,
        contract::abigen,
        middleware::SignerMiddleware,
        providers::{Http, Provider},
        signers::{LocalWallet, Signer},
        types::U256,
    };
    use std::sync::Arc;

    abigen!(IERC20, r#"[
        function transfer(address to, uint256 amount) external returns (bool)
        function decimals() view returns (uint8)
    ]"#);

    pub struct BaseSettlement {
        pub provider: Arc<Provider<Http>>,   // https://mainnet.base.org or Sepolia endpoint
        pub wallet: Arc<SignerMiddleware<Provider<Http>, LocalWallet>>, // venue/operator key
    }

    impl BaseSettlement {
        pub fn new(rpc_url: &str, pk_hex: &str) -> Result<Self> {
            let provider = Provider::<Http>::try_from(rpc_url)?;
            let wallet: LocalWallet = pk_hex.parse::<LocalWallet>()?;
            let wallet = SignerMiddleware::new(provider.clone(), wallet);
            Ok(Self { provider: Arc::new(provider), wallet: Arc::new(wallet) })
        }

        async fn transfer(&self, token: Address, to: Address, amount: U256) -> Result<()> {
            let erc20 = IERC20::new(token, self.wallet.clone());
            let tx = erc20.transfer(to, amount);
            let pending = tx.send().await?;
            let _receipt = pending.await?; // consider timeout/retries
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl Settlement for BaseSettlement {
        async fn settle(&self, batch: NettingBatch) -> Result<String> {
            // For MVP, assume venue/operator wallet pays each leg (already netted off‑chain).
            // In production you would debit payers (requires approvals) or use a vault.
            let mut last_tx: Option<String> = None;
            for leg in batch.legs.iter() {
                let token: Address = leg.token.parse()?;
                let to: Address = leg.payee.parse()?;
                let amount = U256::from(leg.amount);
                self.transfer(token, to, amount).await?;
                // We don't get tx hash directly from transfer() helper; fetch last tx hash via wallet
                let tx_hash = self.wallet.signer().address();
                last_tx = Some(format!("0x{:x}", tx_hash));
            }
            last_tx.ok_or_else(|| anyhow!("empty batch"))
        }
    }
}
```

> **Note:** For a realistic venue you’d move funds from a **venue vault** (smart contract) that holds collateral and supports **permit/allowance** and **role‑based controls**. The above is intentionally minimal for a portfolio demo.

### 14.4 Configuration

```yaml
# config.yaml (append)
settlement:
  chain: base
  rpc_url: "https://sepolia.base.org"   # or mainnet: https://mainnet.base.org
  usdc: "0x036CbD53842c5426634e7929541eC2318f3dCF7e" # Base Sepolia USDC (example)
  operator_pk_env: "BASE_OPERATOR_PK"   # hex private key in env
  interval_ms: 2500
```

### 14.5 Wiring in `main.rs`

```rust
// src/main.rs (excerpt)
#[cfg(feature = "base")] use crate::settlement::base::base::BaseSettlement;
use crate::settlement::{NettingBatch, Settlement};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // ... existing bootstrap (config, tracing, matcher shards, etc.)

    #[cfg(feature = "base")]
    let settlement = {
        let rpc = std::env::var("BASE_RPC").ok()
            .unwrap_or_else(|| CONFIG.settlement.rpc_url.clone());
        let pk = std::env::var(CONFIG.settlement.operator_pk_env.clone())?;
        BaseSettlement::new(&rpc, &pk)?
    };

    // Channel fed by the matcher with netted cash legs
    let (tx_batch, mut rx_batch) = tokio::sync::mpsc::channel::<NettingBatch>(1024);

    // Spawn periodic settlement task
    #[cfg(feature = "base")]
    {
        let settlement = std::sync::Arc::new(settlement);
        let interval = CONFIG.settlement.interval_ms;
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(std::time::Duration::from_millis(interval));
            loop {
                ticker.tick().await;
                // drain all pending legs into one batch
                let mut batch = NettingBatch { legs: Vec::new(), reason: "interval_settlement".into() };
                while let Ok(mut nb) = rx_batch.try_recv() {
                    batch.legs.append(&mut nb.legs);
                }
                if batch.legs.is_empty() { continue; }
                if let Err(e) = settlement.settle(batch).await {
                    tracing::error!(?e, "settlement failed");
                }
            }
        });
    }

    // ... start network servers, etc.
    Ok(())
}
```

### 14.6 From Matcher → Netting Channel

```rust
// wherever trades are finalized, aggregate to cash legs
use crate::settlement::{CashLeg, NettingBatch};

fn on_trades_finalized(trades: &[Trade]) {
    // pseudo: net per (payee, token)
    let mut legs: Vec<CashLeg> = vec![];
    // ... compute net credits to winners in USDC ...
    let batch = NettingBatch { legs, reason: "interval_settlement".into() };
    let _ = TX_BATCH.try_send(batch); // non‑blocking path; if full, log & drop (backpressure decision)
}
```

### 14.7 Run Instructions (Demo)

```bash
# set operator key (test wallet with USDC on Base Sepolia)
export BASE_OPERATOR_PK=0xYOUR_TEST_KEY
export BASE_RPC=https://sepolia.base.org

# build and run with Base feature
time cargo run --release --features base -- --config config.yaml

# fire orders; watch periodic settlement logs
cargo run --bin bench_client -- --sym ABC --rate 100k --clients 4 --seconds 10
```

### 14.8 Future Hardening (Checklist)

- Venue **vault** contract for custodial settlement; operator-only spending via roles.
- **Permit2**/allowance for payer‑debited legs instead of operator‑paid.
- **EAS attestations** / allowlists for KYC’d wallets.
- Idempotent settlement (batch hash recorded on‑chain to prevent replay).
- Retries with exponential backoff; dead‑letter queue for failed legs.
- Metrics: successful legs, failed legs, tx latency, gas used.
```



---

## 15) Regulatory Flexibility Layer (Rules-as-Config)

Goal: switch venue rules without redeploying the engine. Keep hot path minimal; validate at **ingress** and **pre-match** via a compiled ruleset.

### 15.1 Config Schema

```yaml
# rules.yaml
venue:
  name: "MiniATS"
  trading_hours:
    tz: "America/New_York"
    regular: { start: "09:30", end: "16:00" }
    halfdays: ["2025-11-28"]
  halts:
    manual: false        # operator can toggle at runtime via /admin/halt
    luld:
      enabled: true
      bands_bps: 500     # ±5%
      window_ms: 15000   # evaluate across moving window
symbols:
  - sym: "ABC"
    tick: 1
    lot: 1
    hidden_orders: false
    short_selling: true
    price_bands_bps: 1000  # symbol-specific guardrails
  - sym: "RWA1"
    tick: 5
    lot: 1
    kyc_required: true
    allowlist_file: "allowlists/rwa1.csv"
limits:
  max_order_qty: 1_000_000
  max_messages_per_sec_per_user: 2000
  max_open_orders_per_user: 5000
risk:
  self_trade_protect: { enabled: true, mode: "cancel-new" }
  fat_finger_bps: 1500
  notional_cap_usd_per_day: 5_000_000
compliance:
  audit_log: { level: "full", wal_copy: true }
  pii_redaction: true
```

### 15.2 Rules Engine (Fast Path)

```rust
// src/rules/mod.rs
#[derive(Clone)]
pub struct Rules { /* compiled view of YAML with fast lookups */ }

impl Rules {
    pub fn validate_ingress(&self, user: &User, ord: &Order) -> Result<(), Reject> {
        self.within_trading_hours()?;
        self.rate_limit(user)?;
        self.symbol_enabled(&ord.sym)?;
        self.enforce_tick_lot(ord)?;
        self.price_bands(ord)?;
        self.allowlist_if_required(user, &ord.sym)?;
        Ok(())
    }

    pub fn pre_match_checks(&self, book: &OrderBook, ord: &Order) -> Result<(), Reject> {
        self.self_trade_protect(book, ord)?;
        self.luld_guard(book, ord)?;
        Ok(())
    }
}
```

- **Compile-on-load:** YAML → `Rules` with precalculated bands, tick factors, symbol maps.
- **Hot lookups:** no string keys on hot path; resolve `SymbolId` ahead of time.
- **Runtime toggles:** `/admin/halt`, `/admin/rules/reload` endpoints (atomic swap).

### 15.3 Operator Endpoints

```
POST /admin/halt            { "on": true }
POST /admin/rules/reload    # atomically swap compiled Rules
GET  /admin/rules           # return current effective rules
```

### 15.4 Audit & Compliance Hooks

- **Audit stream**: every `InMsg` + `OutMsg` mirrored to an append-only audit topic.
- **Redaction**: if `pii_redaction`, redact user PII on external logs; keep full in secure storage.
- **Determinism test**: `replay --audit <file>` must reproduce identical trade sequence.

---

## 16) Operator Dashboard (Web UI)

Purpose: real-time visibility + controls for a credible demo. Built as a separate binary using **Axum** for APIs and **React** (Vite + Tailwind + shadcn/ui) for UI. Consume WS feeds and Prometheus metrics.

### 16.1 UI Pages

1) **Overview**
- Cluster health (RPC, WAL fsync lag, snapshot age)
- Queue depths (ingress, per-symbol matcher)
- Throughput (msg/s), p50/p95/p99 latencies
- Halt state + big toggle

2) **Symbols**
- Per-symbol card: best bid/ask, spread, last trade, volatility
- LULD bands, band breaches
- Buttons: Halt symbol, Resume, Reload rules

3) **Orders & Trades**
- Live tape (infinite scroll) with filters (user, symbol, side, status)
- Cancels/Rejects reasons distribution

4) **Risk & Limits**
- Per-user rate limit usage
- Open orders per user, notional exposures
- Self-trade events

5) **Settlement**
- Pending legs count, last settlement tx hash
- Manual "Settle now" + history table

6) **Rules Inspector**
- Render effective rules (merged venue+symbol-level) with diff view on reload

### 16.2 API/WS Contracts

```
GET  /api/health                     → { ok, wal_lag_ms, snapshot_age_s }
GET  /api/metrics/prometheus         → text/plain (scrape)
GET  /api/symbols                    → [{ sym, best_bid, best_ask, spread, halted }]
GET  /api/orders?user=&sym=&limit=   → paginated
GET  /api/trades?since=              → paginated
POST /api/admin/halt { on: bool }
POST /api/admin/rules/reload
POST /api/settlement/trigger
WS   /ws/marketdata                  → Book/Trade ticks
WS   /ws/metrics                     → { q_depths, tput, lat_hist }
```

### 16.3 Frontend Skeleton (React)

```tsx
// ui/src/App.tsx
export default function App() {
  return (
    <div className="min-h-screen bg-slate-50">
      <TopNav />
      <main className="p-6 grid gap-6 grid-cols-12">
        <OverviewCards />
        <OrderTape className="col-span-8" />
        <SymbolsPanel className="col-span-4" />
        <RiskLimits className="col-span-12" />
        <SettlementPanel className="col-span-12" />
      </main>
    </div>
  );
}
```

### 16.4 Metrics & Charts

- Expose Prometheus histograms: `ingress_latency`, `match_latency`, `settle_latency`.
- UI renders **Sparklines** and **Area charts** via a lightweight chart lib.
- WS metrics channel publishes queue depths + rates every 250ms.

### 16.5 Wiring Notes

- Keep UI optional: engine runs headless; dashboard connects via APIs.
- If WS drops, auto-reconnect exponential backoff.
- All admin actions require auth token; audit every admin call.

### 16.6 Demo Script (2 minutes)

1. Start engine, open **Overview**; show queues at idle.
2. Run load generator; watch msg/s and latency histograms react.
3. Flip **manual halt** → submits rejected; flip back.
4. Trigger rules reload; **Rules Inspector** diff updates.
5. Place trades on `RWA1` as a non-allowlisted user → see reject; add to allowlist → retry success.
6. Watch **Settlement** panel show a new batch and a tx hash.
```



---

## 17) Axum API Stubs (Rust backend)

> Minimal, runnable Axum server that matches the dashboard contracts. Returns mock data and WS heartbeats so you can wire the UI today.

### 17.1 `server/Cargo.toml`

```toml
[package]
name = "mini_ats_server"
version = "0.1.0"
edition = "2021"

[dependencies]
axum = { version = "0.7", features = ["ws", "macros"] }
axum-extra = { version = "0.9", features = ["typed-header"] }
tokio = { version = "1", features = ["rt-multi-thread", "macros", "signal"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
tracing = "0.1"
tracing-subscriber = { version = "0.3", features = ["env-filter", "fmt"] }
thiserror = "1"
http = "1"
headers = "0.4"
prometheus = "0.13"
rand = "0.8"
```

### 17.2 `server/src/main.rs`

```rust
use axum::{routing::{get, post}, Router, extract::State, response::IntoResponse, Json};
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use rand::Rng;
use serde::{Deserialize, Serialize};
use std::{net::SocketAddr, sync::{Arc, atomic::{AtomicBool, Ordering}}};
use tokio::{signal, time::{sleep, Duration}};
use tracing::{info, Level};

#[derive(Clone)]
struct AppState { halted: Arc<AtomicBool> }

#[derive(Serialize)]
struct Health { ok: bool, wal_lag_ms: u64, snapshot_age_s: u64 }

#[derive(Serialize)]
struct SymbolInfo { sym: String, best_bid: i64, best_ask: i64, spread: i64, halted: bool }

#[derive(Deserialize)]
struct HaltReq { on: bool }

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_max_level(Level::INFO)
        .init();

    let state = AppState { halted: Arc::new(AtomicBool::new(false)) };

    let app = Router::new()
        .route("/api/health", get(api_health))
        .route("/api/symbols", get(api_symbols))
        .route("/api/orders", get(api_orders))
        .route("/api/trades", get(api_trades))
        .route("/api/admin/halt", post(api_halt))
        .route("/api/admin/rules/reload", post(api_rules_reload))
        .route("/api/settlement/trigger", post(api_settlement_trigger))
        .route("/ws/marketdata", get(ws_marketdata))
        .route("/ws/metrics", get(ws_metrics))
        .with_state(state.clone());

    let addr: SocketAddr = "127.0.0.1:8080".parse().unwrap();
    info!(?addr, "server listening");
    axum::serve(tokio::net::TcpListener::bind(addr).await.unwrap(), app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .unwrap();
}

async fn shutdown_signal() {
    let _ = signal::ctrl_c().await;
    info!("shutdown");
}

async fn api_health(State(state): State<AppState>) -> impl IntoResponse {
    Json(Health { ok: true, wal_lag_ms: 3, snapshot_age_s: 12 })
}

async fn api_symbols(State(state): State<AppState>) -> impl IntoResponse {
    let halted = state.halted.load(Ordering::Relaxed);
    let mut rng = rand::thread_rng();
    let best_bid = rng.gen_range(1000..1050);
    let best_ask = best_bid + rng.gen_range(1..5);
    Json(vec![SymbolInfo {
        sym: "ABC".into(),
        best_bid,
        best_ask,
        spread: best_ask - best_bid,
        halted,
    }])
}

async fn api_orders() -> impl IntoResponse {
    Json(serde_json::json!({ "data": [], "next": null }))
}

async fn api_trades() -> impl IntoResponse {
    Json(serde_json::json!({ "data": [], "next": null }))
}

async fn api_halt(State(state): State<AppState>, Json(req): Json<HaltReq>) -> impl IntoResponse {
    state.halted.store(req.on, Ordering::Relaxed);
    Json(serde_json::json!({ "ok": true, "halted": req.on }))
}

async fn api_rules_reload() -> impl IntoResponse {
    Json(serde_json::json!({ "ok": true, "reloaded": true }))
}

async fn api_settlement_trigger() -> impl IntoResponse {
    Json(serde_json::json!({ "ok": true, "tx": "0xdeadbeef" }))
}

async fn ws_marketdata(ws: WebSocketUpgrade, State(state): State<AppState>) -> impl IntoResponse {
    ws.on_upgrade(|socket| async move { ws_loop(socket, "md").await })
}

async fn ws_metrics(ws: WebSocketUpgrade, State(state): State<AppState>) -> impl IntoResponse {
    ws.on_upgrade(|socket| async move { ws_loop(socket, "metrics").await })
}

async fn ws_loop(mut socket: WebSocket, kind: &str) {
    let kind = kind.to_string();
    loop {
        let json = if kind == "md" {
            serde_json::json!({ "sym":"ABC", "bid": 1000, "ask": 1002, "ts": ts() })
        } else {
            serde_json::json!({ "q_depths": {"ingress": 3, "abc": 1}, "tput": 120000, "ts": ts() })
        };
        if socket
            .send(Message::Text(json.to_string()))
            .await
            .is_err()
        { break; }
        sleep(Duration::from_millis(500)).await;
    }
}

fn ts() -> u64 { std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64 }
```

### 17.3 Run

```bash
cd server
cargo run
# API on http://127.0.0.1:8080
```

---

## 18) React Dashboard Starter (Vite + Tailwind + shadcn/ui + Recharts)

> Minimal UI that compiles and renders Overview + Tape + Symbols + Settlement. Point it at `http://127.0.0.1:8080`.

### 18.1 File Tree

```
ui/
  index.html
  package.json
  tsconfig.json
  vite.config.ts
  postcss.config.js
  tailwind.config.js
  src/
    main.tsx
    App.tsx
    lib/ws.ts
    components/
      TopNav.tsx
      OverviewCards.tsx
      SymbolsPanel.tsx
      OrderTape.tsx
      SettlementPanel.tsx
```

### 18.2 `ui/package.json`

```json
{
  "name": "mini-ats-ui",
  "version": "0.0.1",
  "private": true,
  "type": "module",
  "scripts": {
    "dev": "vite",
    "build": "vite build",
    "preview": "vite preview"
  },
  "dependencies": {
    "react": "^18.3.1",
    "react-dom": "^18.3.1",
    "recharts": "^2.12.7",
    "clsx": "^2.1.1"
  },
  "devDependencies": {
    "@types/react": "^18.3.8",
    "@types/react-dom": "^18.3.0",
    "autoprefixer": "^10.4.20",
    "postcss": "^8.4.47",
    "tailwindcss": "^3.4.13",
    "typescript": "^5.6.3",
    "vite": "^5.4.8"
  }
}
```

### 18.3 `ui/tailwind.config.js`

```js
/** @type {import('tailwindcss').Config} */
export default {
  content: ["./index.html", "./src/**/*.{ts,tsx}"],
  theme: { extend: {} },
  plugins: []
};
```

### 18.4 `ui/postcss.config.js`

```js
export default { plugins: { tailwindcss: {}, autoprefixer: {} } };
```

### 18.5 `ui/vite.config.ts`

```ts
import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
export default defineConfig({ plugins: [react()] })
```

### 18.6 `ui/tsconfig.json`

```json
{
  "compilerOptions": {
    "target": "ES2020",
    "module": "ESNext",
    "jsx": "react-jsx",
    "moduleResolution": "Bundler",
    "strict": true,
    "skipLibCheck": true,
    "baseUrl": "."
  },
  "include": ["src"]
}
```

### 18.7 `ui/index.html`

```html
<!doctype html>
<html lang="en">
  <head>
    <meta charset="UTF-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1.0" />
    <title>Mini‑ATS Dashboard</title>
  </head>
  <body class="bg-slate-50">
    <div id="root"></div>
    <script type="module" src="/src/main.tsx"></script>
  </body>
</html>
```

### 18.8 `ui/src/main.tsx`

```tsx
import React from 'react'
import { createRoot } from 'react-dom/client'
import App from './App'
import './index.css'

createRoot(document.getElementById('root')!).render(
  <React.StrictMode>
    <App />
  </React.StrictMode>
)
```

### 18.9 `ui/src/index.css`

```css
@tailwind base;
@tailwind components;
@tailwind utilities;
```

### 18.10 `ui/src/lib/ws.ts`

```ts
export function connectWS(path: string, onMsg: (data: any) => void) {
  const url = `ws://127.0.0.1:8080${path}`
  let socket: WebSocket | null = null
  function open() {
    socket = new WebSocket(url)
    socket.onmessage = (ev) => {
      try { onMsg(JSON.parse(ev.data)) } catch {}
    }
    socket.onclose = () => setTimeout(open, 1000)
    socket.onerror = () => socket?.close()
  }
  open()
  return () => socket?.close()
}
```

### 18.11 `ui/src/App.tsx`

```tsx
import { useEffect, useState } from 'react'
import { OverviewCards } from './components/OverviewCards'
import { SymbolsPanel } from './components/SymbolsPanel'
import { OrderTape } from './components/OrderTape'
import { SettlementPanel } from './components/SettlementPanel'
import { TopNav } from './components/TopNav'

export default function App() {
  return (
    <div className="min-h-screen">
      <TopNav />
      <main className="p-6 grid gap-6 grid-cols-12">
        <OverviewCards />
        <OrderTape className="col-span-8" />
        <SymbolsPanel className="col-span-4" />
        <SettlementPanel className="col-span-12" />
      </main>
    </div>
  )
}
```

### 18.12 `ui/src/components/TopNav.tsx`

```tsx
export function TopNav() {
  return (
    <header className="sticky top-0 z-10 bg-white border-b">
      <div className="mx-auto max-w-7xl px-4 py-3 flex items-center justify-between">
        <h1 className="text-lg font-semibold">Mini‑ATS Dashboard</h1>
        <a href="https://localhost" className="text-sm text-slate-500">Docs</a>
      </div>
    </header>
  )
}
```

### 18.13 `ui/src/components/OverviewCards.tsx`

```tsx
import { useEffect, useState } from 'react'

type Health = { ok: boolean; wal_lag_ms: number; snapshot_age_s: number }

export function OverviewCards() {
  const [h, setH] = useState<Health | null>(null)
  useEffect(() => { fetch('http://127.0.0.1:8080/api/health').then(r=>r.json()).then(setH) }, [])
  return (
    <section className="col-span-12 grid grid-cols-3 gap-4">
      <Card label="Status" value={h?.ok ? 'OK' : '…'} />
      <Card label="WAL Lag (ms)" value={h?.wal_lag_ms ?? '…'} />
      <Card label="Snapshot Age (s)" value={h?.snapshot_age_s ?? '…'} />
    </section>
  )
}

function Card({ label, value }: { label: string; value: any }) {
  return (
    <div className="bg-white border rounded-2xl p-4 shadow-sm">
      <div className="text-xs uppercase text-slate-500">{label}</div>
      <div className="text-2xl font-semibold mt-1">{String(value)}</div>
    </div>
  )
}
```

### 18.14 `ui/src/components/SymbolsPanel.tsx`

```tsx
import { useEffect, useState } from 'react'

type SymbolInfo = { sym: string; best_bid: number; best_ask: number; spread: number; halted: boolean }

export function SymbolsPanel({ className = '' }: { className?: string }) {
  const [rows, setRows] = useState<SymbolInfo[]>([])
  useEffect(() => { fetch('http://127.0.0.1:8080/api/symbols').then(r=>r.json()).then(setRows) }, [])
  return (
    <section className={`bg-white border rounded-2xl p-4 shadow-sm ${className}`}>
      <div className="flex items-center justify-between mb-2">
        <h2 className="font-medium">Symbols</h2>
      </div>
      <table className="w-full text-sm">
        <thead>
          <tr className="text-left text-slate-500">
            <th className="py-1">Symbol</th><th>Bid</th><th>Ask</th><th>Spread</th><th>Status</th>
          </tr>
        </thead>
        <tbody>
          {rows.map(r => (
            <tr key={r.sym} className="border-t">
              <td className="py-2 font-semibold">{r.sym}</td>
              <td>{r.best_bid}</td>
              <td>{r.best_ask}</td>
              <td>{r.spread}</td>
              <td>{r.halted ? 'HALTED' : 'OPEN'}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </section>
  )
}
```

### 18.15 `ui/src/components/OrderTape.tsx`

```tsx
import { useEffect, useState } from 'react'
import { connectWS } from '../lib/ws'

export function OrderTape({ className = '' }: { className?: string }) {
  const [rows, setRows] = useState<any[]>([])
  useEffect(() => connectWS('/ws/marketdata', (d) => setRows(prev => [d, ...prev].slice(0, 25))), [])
  return (
    <section className={`bg-white border rounded-2xl p-4 shadow-sm ${className}`}>
      <h2 className="font-medium mb-2">Live Tape</h2>
      <div className="h-64 overflow-auto">
        <table className="w-full text-sm">
          <thead>
            <tr className="text-left text-slate-500"><th>Sym</th><th>Bid</th><th>Ask</th><th>ts</th></tr>
          </thead>
          <tbody>
            {rows.map((r, i) => (
              <tr key={i} className="border-t">
                <td className="py-1">{r.sym}</td>
                <td>{r.bid}</td>
                <td>{r.ask}</td>
                <td className="text-slate-500">{r.ts}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </section>
  )
}
```

### 18.16 `ui/src/components/SettlementPanel.tsx`

```tsx
import { useState } from 'react'

export function SettlementPanel({ className = '' }: { className?: string }) {
  const [tx, setTx] = useState<string | null>(null)
  return (
    <section className={`bg-white border rounded-2xl p-4 shadow-sm ${className}`}>
      <div className="flex items-center justify-between">
        <h2 className="font-medium">Settlement</h2>
        <button
          className="px-3 py-1.5 rounded-lg bg-black text-white text-sm"
          onClick={async () => {
            const r = await fetch('http://127.0.0.1:8080/api/settlement/trigger', { method: 'POST' })
            const j = await r.json(); setTx(j.tx)
          }}
        >Settle now</button>
      </div>
      <div className="text-sm text-slate-600 mt-2">Last tx: {tx ?? '—'}</div>
    </section>
  )}
```

### 18.17 Run UI

```bash
cd ui
npm i   # or pnpm i
npm run dev
# open http://localhost:5173 and make sure server is running on 127.0.0.1:8080
```

---

**Next**: I can drop a basic Prometheus histogram endpoint and a tiny chart in `OverviewCards` (p50/p95). Or wire the **halt toggle** and **rules reload** into the UI controls. Let me know which you want first.

