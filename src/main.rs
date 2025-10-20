mod config;
mod engine;
mod network;
mod persistence;
mod metrics;

use crate::config::Config;
use crate::engine::{book::OrderBook, order::Order};
use crate::network::protocol::InMsg;
use crate::persistence::{save_snapshot, read_wal_records, find_latest_snapshot, save_snapshot_seq};
use mini_ats::rules;
use clap::Parser;
use anyhow::Result;
use tokio::{signal, time::{interval, Duration}};
use tracing::{info, Level};

#[derive(Parser, Debug, Clone)]
struct Opts {
    #[arg(long)]
    data_dir: Option<String>,
    #[arg(long, default_value_t = false)]
    replay_on_start: bool,
    #[arg(long, default_value_t = false)]
    replay_only: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_max_level(Level::INFO)
        .init();

    let opts = Opts::parse();
    let mut config = Config::default();
    if let Some(dir) = &opts.data_dir {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(dir.join("snapshots")).ok();
        std::fs::create_dir_all(dir.join("wal")).ok();
        config.snapshot_path = dir.join("snapshots").join("snap_000001.bin").to_string_lossy().to_string();
        config.wal_path = dir.join("wal").join("000001_current.wal").to_string_lossy().to_string();
    }
    config.replay_on_start = opts.replay_on_start;
    info!(?config, "starting mini-ats");

    // Initialize metrics registry
    crate::metrics::init();

    // Load rules on startup
    let rules_path = std::env::var("RULES_PATH").unwrap_or_else(|_| "rules.yaml".into());
    if let Ok(r) = rules::Rules::from_file(std::path::Path::new(&rules_path), 1) { rules::store::swap(r); }

    // Initialize shared order book
    let shared_book = std::sync::Arc::new(parking_lot::Mutex::new(OrderBook::new()));

    // Attempt snapshot load
    if let Some((snap_path, _seq)) = find_latest_snapshot(std::path::Path::new("data/snapshots")) {
        if let Ok(snap) = crate::persistence::load_snapshot::<OrderBook>(snap_path) {
            *shared_book.lock() = snap;
        }
    }
    // Optional WAL replay (simple: read single WAL file of InMsg frames)
    if config.replay_on_start {
        if let Ok(records) = read_wal_records::<InMsg>(std::path::Path::new(&config.wal_path)) {
            let mut ob = shared_book.lock();
            for rec in records {
                apply_inmsg(&mut ob, rec);
            }
            drop(ob);
        }
    }

    if opts.replay_only {
        // Print simple summary and exit
        let ob = shared_book.lock();
        info!(best_bid=?ob.best_bid(), best_ask=?ob.best_ask(), "replay-only summary");
        return Ok(());
    }

    // Start servers
    let servers = network::server::start_servers(config.clone(), shared_book.clone()).await?;
    info!("servers started");

    // Periodic snapshot task of the shared order book
    let data_snap_dir = std::path::PathBuf::from("data/snapshots");
    let book_for_snap = shared_book.clone();
    tokio::spawn(async move {
        let mut tick = interval(Duration::from_millis(5_000));
        let mut seq: u64 = 0;
        loop {
            tick.tick().await;
            let state = book_for_snap.lock().clone();
            if let Ok(next) = save_snapshot_seq(&data_snap_dir, &state) { seq = next; let _ = crate::persistence::rotate_wal(seq + 1); }
        }
    });

    // Wait for Ctrl+C
    let _ = signal::ctrl_c().await;
    info!("shutdown");

    // Graceful shutdown of servers
    servers.shutdown().await;
    Ok(())
}

fn apply_inmsg(book: &mut OrderBook, msg: InMsg) {
    match msg {
        InMsg::New(ord) => {
            let now = now_ns();
            let mut res = book.match_order(ord.clone(), now);
            if let Some(rem) = res.remaining.take() { book.rest_order(rem); }
        }
        InMsg::Cancel { id } => { let _ = book.cancel(&id); }
        InMsg::Ping => {}
    }
}

fn now_ns() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() as u64
}


