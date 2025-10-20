use crate::engine::book::OrderBook;
use crate::engine::order::{Order, Trade, Side, OrdType, Price, Qty};

#[derive(Default)]
pub struct MatchResult {
    pub trades: Vec<Trade>,
    pub filled_qty: Qty,
    pub remaining: Option<Order>,
}

impl OrderBook {
    pub fn match_order(&mut self, mut taker: Order, now_ts: u64) -> MatchResult {
        let mut res = MatchResult::default();
        let cross = |side: Side, limit_px: Option<Price>, this: &mut OrderBook, taker: &mut Order, trades: &mut Vec<Trade>, filled_qty: &mut Qty| {
            match side {
                Side::Buy => {
                    loop {
                        let best_ask_px = match this.best_ask() { Some(px) => px, None => break };
                        if let Some(lp) = limit_px { if best_ask_px > lp { break; } }
                        let mut level = match this.asks.remove(&best_ask_px) { Some(l) => l, None => break };
                        while taker.qty > 0 {
                            if let Some(mut maker) = level.orders.pop_front() {
                                let fill = taker.qty.min(maker.qty);
                                maker.qty -= fill;
                                taker.qty -= fill;
                                *filled_qty += fill;
                                level.total -= fill;
                                trades.push(Trade { maker: maker.id, taker: taker.id, sym: taker.sym, px: best_ask_px, qty: fill, ts: now_ts });
                                if maker.qty > 0 { level.orders.push_front(maker); break; }
                            } else { break; }
                        }
                        if !level.orders.is_empty() { this.asks.insert(best_ask_px, level); }
                        if taker.qty == 0 { break; }
                    }
                }
                Side::Sell => {
                    loop {
                        let best_bid_px = match this.best_bid() { Some(px) => px, None => break };
                        if let Some(lp) = limit_px { if best_bid_px < lp { break; } }
                        let mut level = match this.bids.remove(&best_bid_px) { Some(l) => l, None => break };
                        while taker.qty > 0 {
                            if let Some(mut maker) = level.orders.pop_front() {
                                let fill = taker.qty.min(maker.qty);
                                maker.qty -= fill;
                                taker.qty -= fill;
                                *filled_qty += fill;
                                level.total -= fill;
                                trades.push(Trade { maker: maker.id, taker: taker.id, sym: taker.sym, px: best_bid_px, qty: fill, ts: now_ts });
                                if maker.qty > 0 { level.orders.push_front(maker); break; }
                            } else { break; }
                        }
                        if !level.orders.is_empty() { this.bids.insert(best_bid_px, level); }
                        if taker.qty == 0 { break; }
                    }
                }
            }
        };

        match taker.typ {
            OrdType::Market => cross(taker.side, None, self, &mut taker, &mut res.trades, &mut res.filled_qty),
            OrdType::Limit => cross(taker.side, Some(taker.px), self, &mut taker, &mut res.trades, &mut res.filled_qty),
        }

        if taker.qty > 0 && matches!(taker.typ, OrdType::Limit) {
            res.remaining = Some(taker);
        }
        res
    }
}


