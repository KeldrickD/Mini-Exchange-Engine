use once_cell::sync::Lazy;
use prometheus::{Encoder, HistogramOpts, Histogram, IntCounter, TextEncoder, Registry};

pub static REGISTRY: Lazy<Registry> = Lazy::new(Registry::new);

pub static ORDERS_TOTAL: Lazy<IntCounter> = Lazy::new(|| {
    let c = IntCounter::new("orders_total", "Total inbound orders").unwrap();
    REGISTRY.register(Box::new(c.clone())).unwrap();
    c
});
pub static TRADES_TOTAL: Lazy<IntCounter> = Lazy::new(|| {
    let c = IntCounter::new("trades_total", "Total trades executed").unwrap();
    REGISTRY.register(Box::new(c.clone())).unwrap();
    c
});
pub static REJECTS_TOTAL: Lazy<IntCounter> = Lazy::new(|| {
    let c = IntCounter::new("rejects_total", "Total rejects (ingress/rules/halt)").unwrap();
    REGISTRY.register(Box::new(c.clone())).unwrap();
    c
});
pub static MATCH_LATENCY_US: Lazy<Histogram> = Lazy::new(|| {
    let opts = HistogramOpts::new("match_latency_us", "Matcher latency (µs)")
        .buckets(vec![1.0,2.0,5.0,10.0,20.0,30.0,50.0,75.0,100.0,150.0,200.0,300.0,500.0,1000.0]);
    let h = Histogram::with_opts(opts).unwrap();
    REGISTRY.register(Box::new(h.clone())).unwrap();
    h
});

pub fn scrape_text() -> String {
    let mut buf = Vec::new();
    TextEncoder::new().encode(&REGISTRY.gather(), &mut buf).ok();
    String::from_utf8(buf).unwrap_or_default()
}

pub fn init() {
    // Touch statics to force registration in the global REGISTRY
    let _ = ORDERS_TOTAL.get();
    let _ = TRADES_TOTAL.get();
    let _ = REJECTS_TOTAL.get();
    let _ = MATCH_LATENCY_US.get_sample_count();
}


