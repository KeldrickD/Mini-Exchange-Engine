use serde::{Deserialize, Serialize};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

pub type Price = i64;
pub type Qty = i64;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct OrderId(pub u64);

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct SymbolId(pub u32);

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[repr(u8)]
pub enum Side { Buy = 0, Sell = 1 }

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[repr(u8)]
pub enum OrdType { Limit = 0, Market = 1 }

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Order {
    pub id: OrderId,
    pub ts: u64,
    pub sym: SymbolId,
    pub side: Side,
    pub typ: OrdType,
    pub px: Price,
    pub qty: Qty,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Trade {
    pub maker: OrderId,
    pub taker: OrderId,
    pub sym: SymbolId,
    pub px: Price,
    pub qty: Qty,
    pub ts: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum InstrumentKind { Equity, Tokenized }

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Position {
    pub owner: String,
    pub sym: SymbolId,
    pub qty: Qty,
    pub onchain_qty: Qty,
}

pub fn symbol_id_for(sym: &str) -> SymbolId {
    // Stable hash to SymbolId for demo purposes
    let mut h = DefaultHasher::new();
    sym.hash(&mut h);
    SymbolId((h.finish() % (u32::MAX as u64)) as u32)
}


