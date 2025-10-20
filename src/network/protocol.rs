use crate::engine::order::{Order, OrderId, Trade};
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub enum InMsg {
    New(Order),
    Cancel { id: OrderId },
    Ping,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum OutMsg {
    Ack(OrderId),
    Trade(Trade),
    Rej { id: Option<OrderId>, code: u8 },
    Book { best_bid: Option<i64>, best_ask: Option<i64> },
    Pong,
}


