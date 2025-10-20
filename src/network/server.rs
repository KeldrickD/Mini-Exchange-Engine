use crate::config::Config;
use crate::engine::book::OrderBook;
use crate::network::protocol::{InMsg, OutMsg};
use crate::persistence::{Wal, set_global_wal, rotate_wal};
use crate::rules;
use axum::{extract::State, response::IntoResponse, routing::{get, post}, Json, Router};
use axum::extract::ws::{WebSocketUpgrade, WebSocket, Message};
use serde::Serialize;
use tower_http::cors::{Any, CorsLayer};
use crate::metrics;
use anyhow::Result;
use parking_lot::Mutex;
use std::{net::SocketAddr, sync::Arc};
use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::{TcpListener, TcpStream}};
use tracing::{error, info};

#[derive(Clone)]
pub struct Servers { inner: Arc<Inner> }

struct Inner { running: Arc<Mutex<bool>> }

impl Servers { pub async fn shutdown(&self) { *self.inner.running.lock() = false; } }

pub async fn start_servers(config: Config, book: Arc<Mutex<OrderBook>>) -> Result<Servers> {
    let halted = Arc::new(Mutex::new(false));
    let (tx_md, _rx_unused) = tokio::sync::broadcast::channel::<String>(1024);
    let wal_path = std::path::PathBuf::from(config.wal_path.clone());
    let wal = Arc::new(Mutex::new(Wal::open(wal_path)?));
    set_global_wal(wal.clone());
    let addr: SocketAddr = config.bind_addr.parse()?;
    let listener = TcpListener::bind(addr).await?;
    info!(?addr, "tcp server listening");

    tokio::spawn(run_accept_loop(listener, book.clone(), halted.clone(), tx_md.clone(), wal.clone()));

    // Start WS server
    let ws_state = WsState { tx: tx_md.clone(), book: book.clone(), halted: halted.clone() };
    let cors = CorsLayer::new().allow_origin(Any).allow_methods(Any).allow_headers(Any);
    let ws_app = Router::new()
        .route("/ws/marketdata", get(ws_marketdata))
        .route("/api/health", get(api_health))
        .route("/api/symbols", get(api_symbols))
        .route("/api/settlement/trigger", post(api_settlement_trigger))
        .route("/api/admin/halt", post(api_halt))
        .route("/api/admin/rules/reload", post(api_rules_reload))
        .route("/api/metrics/prometheus", get(api_metrics_prom))
        .route("/api/metrics/summary", get(api_metrics_summary))
        .with_state(ws_state)
        .layer(cors);
    let ws_addr: SocketAddr = config.ws_addr.parse()?;
    tokio::spawn(async move {
        info!(?ws_addr, "ws server listening");
        axum::serve(tokio::net::TcpListener::bind(ws_addr).await.unwrap(), ws_app)
            .await
            .unwrap();
    });

    Ok(Servers { inner: Arc::new(Inner { running: Arc::new(Mutex::new(true)) }) })
}

async fn run_accept_loop(listener: TcpListener, book: Arc<Mutex<OrderBook>>, halted: Arc<Mutex<bool>>, tx_md: tokio::sync::broadcast::Sender<String>, wal: Arc<Mutex<Wal>>) {
    loop {
        match listener.accept().await {
            Ok((sock, peer)) => {
                let book = book.clone();
                let halted = halted.clone();
                let tx_md = tx_md.clone();
                let wal = wal.clone();
                tokio::spawn(async move {
                    if let Err(e) = handle_conn(sock, book, halted, tx_md, wal).await { error!(?e, "conn error"); }
                    info!(?peer, "connection closed");
                });
            }
            Err(e) => { error!(?e, "accept error"); }
        }
    }
}

async fn handle_conn(mut sock: TcpStream, book: Arc<Mutex<OrderBook>>, halted: Arc<Mutex<bool>>, tx_md: tokio::sync::broadcast::Sender<String>, wal: Arc<Mutex<Wal>>) -> Result<()> {
    // Simple framing: u32 length prefix + bincode payload
    loop {
        let mut len_buf = [0u8; 4];
        if sock.read_exact(&mut len_buf).await.is_err() { break; }
        let len = u32::from_le_bytes(len_buf) as usize;
        let mut buf = vec![0u8; len];
        sock.read_exact(&mut buf).await?;
        let msg: InMsg = bincode::deserialize(&buf)?;
        match msg {
            InMsg::New(ord) => {
                // WAL (framed with kind=1, payload=bincode(InMsg::New))
                let _ = wal.lock().append_framed(1, &bincode::serialize(&InMsg::New(ord.clone())).unwrap_or_default());
                if *halted.lock() { 
                    metrics::REJECTS_TOTAL.inc();
                    send(&mut sock, &OutMsg::Rej { id: Some(ord.id), code: 100 }).await?; 
                    continue; 
                }
                // Minimal rules enforcement: check ABC enabled flag
                {
                    let r = crate::rules::store::get();
                    if let Some(sr) = r.by_sym.get("ABC") {
                        if !sr.enabled {
                            metrics::REJECTS_TOTAL.inc();
                            send(&mut sock, &OutMsg::Rej { id: Some(ord.id), code: 103 }).await?;
                            continue;
                        }
                    }
                }
                let outs = {
                    let mut ob = book.lock();
                    let now = now_ns();
                    metrics::ORDERS_TOTAL.inc();
                    let t0 = std::time::Instant::now();
                    let mut res = ob.match_order(ord.clone(), now);
                    let mut outs = vec![OutMsg::Ack(ord.id)];
                    for t in res.trades.iter() { 
                        outs.push(OutMsg::Trade(t.clone()));
                        metrics::TRADES_TOTAL.inc();
                        let json = serde_json::to_string(t).unwrap_or_default();
                        let _ = tx_md.send(json);
                    }
                    let us = t0.elapsed().as_micros() as f64;
                    metrics::MATCH_LATENCY_US.observe(us);
                    if let Some(rem) = res.remaining.take() { ob.rest_order(rem); }
                    let best_bid = ob.best_bid();
                    let best_ask = ob.best_ask();
                    outs.push(OutMsg::Book { best_bid, best_ask });
                    let book_json = serde_json::to_string(&outs.last().unwrap()).unwrap_or_default();
                    let _ = tx_md.send(book_json);
                    outs
                };
                for out in outs { send(&mut sock, &out).await?; }
            }
            InMsg::Cancel { id } => {
                // WAL (framed with kind=2, payload=bincode(InMsg::Cancel))
                let _ = wal.lock().append_framed(2, &bincode::serialize(&InMsg::Cancel { id }).unwrap_or_default());
                let ok = book.lock().cancel(&id);
                let out = if ok { OutMsg::Ack(id) } else { OutMsg::Rej { id: Some(id), code: 1 } };
                if !ok { metrics::REJECTS_TOTAL.inc(); }
                send(&mut sock, &out).await?;
            }
            InMsg::Ping => {
                send(&mut sock, &OutMsg::Pong).await?;
            }
        }
    }
    Ok(())
}

async fn send(sock: &mut TcpStream, msg: &OutMsg) -> Result<()> {
    let bytes = bincode::serialize(msg)?;
    let len = (bytes.len() as u32).to_le_bytes();
    sock.write_all(&len).await?;
    sock.write_all(&bytes).await?;
    Ok(())
}

fn now_ns() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() as u64
}

// WS server state and handler
#[derive(Clone)]
struct WsState { tx: tokio::sync::broadcast::Sender<String>, book: Arc<Mutex<OrderBook>>, halted: Arc<Mutex<bool>> }

async fn ws_marketdata(ws: WebSocketUpgrade, State(state): State<WsState>) -> impl IntoResponse {
    ws.on_upgrade(move |socket| ws_loop(socket, state))
}

async fn ws_loop(mut socket: WebSocket, state: WsState) {
    let mut rx = state.tx.subscribe();
    loop {
        match rx.recv().await {
            Ok(text) => {
                if socket.send(Message::Text(text)).await.is_err() { break; }
            }
            Err(_) => break,
        }
    }
}

// Simple HTTP endpoints
#[derive(Serialize)]
struct Health { ok: bool, halted: bool, rules_version: u64, snapshot_seq: u64, replayed_events: u64, wal_open_file: String }

async fn api_health(State(state): State<WsState>) -> impl IntoResponse {
    let rv = rules::store::get().version;
    Json(Health { ok: true, halted: *state.halted.lock(), rules_version: rv, snapshot_seq: 0, replayed_events: 0, wal_open_file: String::new() })
}

#[derive(Serialize)]
struct SymbolInfo { sym: String, best_bid: Option<i64>, best_ask: Option<i64>, spread: Option<i64> }

async fn api_symbols(State(state): State<WsState>) -> impl IntoResponse {
    let ob = state.book.lock();
    let best_bid = ob.best_bid();
    let best_ask = ob.best_ask();
    let spread = match (best_bid, best_ask) { (Some(b), Some(a)) => Some(a - b), _ => None };
    Json(vec![SymbolInfo { sym: "ABC".into(), best_bid, best_ask, spread }])
}

async fn api_settlement_trigger() -> impl IntoResponse {
    Json(serde_json::json!({ "ok": true, "tx": "0xdeadbeef" }))
}

// Admin endpoints
#[derive(serde::Deserialize)]
struct HaltReq { on: bool }

async fn api_halt(State(state): State<WsState>, Json(req): Json<HaltReq>) -> impl IntoResponse {
    *state.halted.lock() = req.on;
    Json(serde_json::json!({ "ok": true, "halted": req.on }))
}

#[derive(serde::Deserialize)]
struct ReloadReq { path: Option<String> }

async fn api_rules_reload(Json(req): Json<ReloadReq>) -> impl IntoResponse {
    let path = req.path.unwrap_or_else(|| std::env::var("RULES_PATH").unwrap_or("rules.yaml".into())) ;
    let cur_ver = rules::store::get().version;
    let res = match rules::Rules::from_file(std::path::Path::new(&path), cur_ver + 1) {
        Ok(r) => Json(serde_json::json!({ "ok": true, "version": cur_ver + 1 })),
        Err(e) => Json(serde_json::json!({ "ok": false, "err": e.to_string() })),
    };
    if res.0.get("ok").and_then(|v| v.as_bool()).unwrap_or(false) {
        if let Ok(r) = rules::Rules::from_file(std::path::Path::new(&path), cur_ver + 1) {
            rules::store::swap(r);
        }
    }
    res
}

async fn api_metrics_prom() -> impl IntoResponse {
    use axum::response::Html;
    Html(metrics::scrape_text())
}

#[derive(Serialize)]
struct LatSummary { p50: f64, p95: f64, p99: f64, orders: u64, trades: u64, rejects: u64 }

async fn api_metrics_summary() -> impl IntoResponse {
    use prometheus::proto::MetricType;
    let mfs = metrics::REGISTRY.gather();
    let mut orders = 0u64; let mut trades = 0u64; let mut rejects = 0u64;
    let mut p50=0.0; let mut p95=0.0; let mut p99=0.0;
    for mf in mfs {
        let name = mf.get_name();
        match mf.get_field_type() {
            MetricType::COUNTER => {
                let v = mf.get_metric().iter().map(|m| m.get_counter().get_value()).sum::<f64>() as u64;
                if name=="orders_total" { orders=v; }
                if name=="trades_total" { trades=v; }
                if name=="rejects_total" { rejects=v; }
            }
            MetricType::HISTOGRAM => {
                if name=="match_latency_us" {
                    if let Some(hm) = mf.get_metric().first() {
                        let hist = hm.get_histogram();
                        let buckets = hist.get_bucket();
                        let total = buckets.last().map(|b| b.get_cumulative_count()).unwrap_or(0);
                        let want = |q: f64| (total as f64 * q).ceil() as u64;
                        let p50n = want(0.50); let p95n = want(0.95); let p99n = want(0.99);
                        let mut seen=0u64;
                        for b in buckets {
                            seen = b.get_cumulative_count();
                            let ub = b.get_upper_bound();
                            if p50==0.0 && seen>=p50n { p50 = ub; }
                            if p95==0.0 && seen>=p95n { p95 = ub; }
                            if p99==0.0 && seen>=p99n { p99 = ub; break; }
                        }
                    }
                }
            }
            _ => {}
        }
    }
    Json(LatSummary { p50, p95, p99, orders, trades, rejects })
}


