use criterion::{criterion_group, criterion_main, Criterion, black_box};
use mini_ats::engine::{book::OrderBook, order::{Order, OrderId, SymbolId, Side, OrdType}};

fn bench_crossing(c: &mut Criterion) {
    c.bench_function("cross 1k buys", |b| {
        b.iter(|| {
            let mut ob = OrderBook::new();
            let sym = SymbolId(1);
            // seed asks
            for i in 0..1000 {
                let ask = Order { id: OrderId(1_000_000 + i), ts: 0, sym, side: Side::Sell, typ: OrdType::Limit, px: 1000 + (i as i64 % 10), qty: 1 };
                ob.rest_order(ask);
            }
            // crossing buys
            for i in 0..1000 {
                let mut buy = Order { id: OrderId(i as u64), ts: 0, sym, side: Side::Buy, typ: OrdType::Market, px: 0, qty: 1 };
                let res = ob.match_order(buy, 0);
                black_box(res.trades.len());
            }
        })
    });
}

criterion_group!(benches, bench_crossing);
criterion_main!(benches);


