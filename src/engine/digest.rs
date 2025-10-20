use crate::engine::book::OrderBook;

pub fn book_digest(book: &OrderBook) -> String {
    let mut hasher = blake3::Hasher::new();
    for (px, lvl) in book.bids.iter() { hasher.update(&px.to_le_bytes()); hasher.update(&lvl.total.to_le_bytes()); }
    hasher.update(&[0xFF]);
    for (px, lvl) in book.asks.iter() { hasher.update(&px.to_le_bytes()); hasher.update(&lvl.total.to_le_bytes()); }
    hasher.finalize().to_hex().to_string()
}


