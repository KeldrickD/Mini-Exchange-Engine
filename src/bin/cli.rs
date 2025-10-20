use clap::{Parser, Subcommand};
use mini_ats::engine::order::{Order, OrderId, SymbolId, Side, OrdType};
use mini_ats::network::client::send_order;

#[derive(Parser)]
#[command(name = "mini-ats-cli")] 
#[command(about = "CLI for submitting orders to Mini-ATS")] 
struct Cli {
    #[arg(long, default_value = "127.0.0.1:9000")] addr: String,
    #[command(subcommand)] cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    Buy { sym: String, px: i64, qty: i64 },
    Sell { sym: String, px: i64, qty: i64 },
    MktBuy { sym: String, qty: i64 },
    MktSell { sym: String, qty: i64 },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let sym = SymbolId(1); // simple demo; could hash string to id
    let id = OrderId(rand::random());
    let (typ, side, px, qty) = match cli.cmd {
        Cmd::Buy { sym: _, px, qty } => (OrdType::Limit, Side::Buy, px, qty),
        Cmd::Sell { sym: _, px, qty } => (OrdType::Limit, Side::Sell, px, qty),
        Cmd::MktBuy { sym: _, qty } => (OrdType::Market, Side::Buy, 0, qty),
        Cmd::MktSell { sym: _, qty } => (OrdType::Market, Side::Sell, 0, qty),
    };
    let ord = Order { id, ts: now_ns(), sym, side, typ, px, qty };
    let outs = send_order(&cli.addr, ord).await?;
    for o in outs { println!("{:?}", o); }
    Ok(())
}

fn now_ns() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() as u64
}


