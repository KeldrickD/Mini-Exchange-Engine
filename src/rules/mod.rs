use serde::Deserialize;
use std::{collections::HashMap};

#[derive(Debug, Deserialize, Clone)]
pub struct RulesFile { pub venue: Venue, pub symbols: Vec<SymbolRule>, pub limits: Limits }

#[derive(Debug, Deserialize, Clone)]
pub struct Venue { pub tz: String, pub trading_hours: TradingHours, pub manual_halt: bool, pub luld: Luld }
#[derive(Debug, Deserialize, Clone)] pub struct TradingHours { pub start: String, pub end: String }
#[derive(Debug, Deserialize, Clone)] pub struct Luld { pub enabled: bool, pub bands_bps: u32, pub window_ms: u64 }

#[derive(Debug, Deserialize, Clone)]
pub struct SymbolRule {
    pub sym: String,
    pub tick: i64,
    pub lot: i64,
    pub price_bands_bps: i64,
    pub stp: Option<Stp>,
    pub enabled: bool,
}
#[derive(Debug, Deserialize, Clone)] pub struct Stp { pub enabled: bool, pub mode: String }

#[derive(Debug, Deserialize, Clone)]
pub struct Limits { pub max_order_qty: i64, pub max_msgs_per_sec_per_user: u64 }

#[derive(Clone)]
pub struct Rules {
    pub tz: String,
    pub hours_start_min: u16,
    pub hours_end_min: u16,
    pub manual_halt: bool,
    pub luld: Luld,
    pub limits: Limits,
    pub by_sym: HashMap<String, CompiledSym>,
    pub version: u64,
}

#[derive(Clone)]
pub struct CompiledSym {
    pub tick: i64,
    pub lot: i64,
    pub price_bands_bps: i64,
    pub stp_enabled: bool,
    pub stp_mode_cancel_new: bool,
    pub enabled: bool,
}

fn parse_hhmm(s: &str) -> u16 {
    let (h, m) = s.split_once(':').unwrap_or(("00","00"));
    (h.parse::<u16>().unwrap_or(0))*60 + (m.parse::<u16>().unwrap_or(0))
}

impl Rules {
    pub fn from_file(path: &std::path::Path, version: u64) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path)?;
        let f: RulesFile = serde_yaml::from_str(&text)?;
        let mut by_sym = HashMap::new();
        for s in f.symbols {
            by_sym.insert(s.sym.clone(), CompiledSym{
                tick: s.tick, lot: s.lot, price_bands_bps: s.price_bands_bps,
                stp_enabled: s.stp.as_ref().map(|x| x.enabled).unwrap_or(false),
                stp_mode_cancel_new: s.stp.as_ref().map(|x| x.mode == "cancel-new").unwrap_or(true),
                enabled: s.enabled,
            });
        }
        Ok(Self{
            tz: f.venue.tz,
            hours_start_min: parse_hhmm(&f.venue.trading_hours.start),
            hours_end_min: parse_hhmm(&f.venue.trading_hours.end),
            manual_halt: f.venue.manual_halt,
            luld: f.venue.luld,
            limits: f.limits,
            by_sym,
            version,
        })
    }
}

pub mod store {
    use super::Rules;
    use arc_swap::ArcSwap;
    use once_cell::sync::Lazy;
    use std::sync::Arc;

    pub static RULES: Lazy<ArcSwap<Rules>> = Lazy::new(|| ArcSwap::from_pointee(
        Rules{ tz:"UTC".into(), hours_start_min:0, hours_end_min:24*60, manual_halt:false,
               luld: super::Luld{enabled:false,bands_bps:0,window_ms:0},
               limits: super::Limits{max_order_qty:i64::MAX, max_msgs_per_sec_per_user:u64::MAX},
               by_sym: Default::default(), version: 0 }
    ));

    pub fn swap(new_rules: Rules) { RULES.store(Arc::new(new_rules)); }
    pub fn get() -> Arc<Rules> { RULES.load_full() }
}


