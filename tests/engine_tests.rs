use mini_ats::engine::{book::OrderBook, order::{Order, OrderId, SymbolId, Side, OrdType}};

#[test]
fn limit_cross_executes() {
    let mut ob = OrderBook::new();
    let sym = SymbolId(1);
    // Rest an ask at 100
    ob.rest_order(Order { id: OrderId(1), ts: 0, sym, side: Side::Sell, typ: OrdType::Limit, px: 100, qty: 10 });
    // Place a buy at 101 for 4
    let res = ob.match_order(Order { id: OrderId(2), ts: 0, sym, side: Side::Buy, typ: OrdType::Limit, px: 101, qty: 4 }, 0);
    assert_eq!(res.trades.iter().map(|t| t.qty).sum::<i64>(), 4);
}


