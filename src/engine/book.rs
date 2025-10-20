use crate::engine::order::{Order, OrderId, Price, Qty, Side};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque, HashMap};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PriceLevel {
    pub px: Price,
    pub total: Qty,
    pub orders: VecDeque<Order>,
}

impl PriceLevel {
    pub fn new(px: Price) -> Self { Self { px, total: 0, orders: VecDeque::new() } }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct OrderBook {
    pub bids: BTreeMap<Price, PriceLevel>, // highest price last with standard BTreeMap iteration reverse
    pub asks: BTreeMap<Price, PriceLevel>, // lowest price first
    pub live: HashMap<OrderId, (Side, Price, Qty)>,
}

impl OrderBook {
    pub fn new() -> Self { Self::default() }

    pub fn best_bid(&self) -> Option<Price> {
        self.bids.keys().next_back().copied()
    }

    pub fn best_ask(&self) -> Option<Price> {
        self.asks.keys().next().copied()
    }

    pub fn rest_order(&mut self, order: Order) {
        let side_map = match order.side { Side::Buy => &mut self.bids, Side::Sell => &mut self.asks };
        let level = side_map.entry(order.px).or_insert_with(|| PriceLevel::new(order.px));
        level.total += order.qty;
        level.orders.push_back(order.clone());
        self.live.insert(order.id, (order.side, order.px, order.qty));
    }

    pub fn cancel(&mut self, id: &OrderId) -> bool {
        if let Some((side, px, _qty)) = self.live.remove(id) {
            let side_map = match side { Side::Buy => &mut self.bids, Side::Sell => &mut self.asks };
            if let Some(level) = side_map.get_mut(&px) {
                if let Some(pos) = level.orders.iter().position(|o| &o.id == id) {
                    let ord = level.orders.remove(pos).unwrap();
                    level.total -= ord.qty;
                    if level.orders.is_empty() { side_map.remove(&px); }
                    return true;
                }
            }
        }
        false
    }
}


