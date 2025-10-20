use crate::engine::order::Order;
use crate::network::protocol::{InMsg, OutMsg};
use anyhow::Result;
use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::TcpStream};

pub async fn send_order(addr: &str, order: Order) -> Result<Vec<OutMsg>> {
    let mut sock = TcpStream::connect(addr).await?;
    send(&mut sock, &InMsg::New(order)).await?;
    // Read until we receive Book snapshot, then return
    let mut outs = vec![];
    loop {
        let mut len_buf = [0u8; 4];
        sock.read_exact(&mut len_buf).await?;
        let len = u32::from_le_bytes(len_buf) as usize;
        let mut buf = vec![0u8; len];
        sock.read_exact(&mut buf).await?;
        let out: OutMsg = bincode::deserialize(&buf)?;
        let is_book = matches!(out, OutMsg::Book { .. });
        outs.push(out);
        if is_book { break; }
    }
    Ok(outs)
}

async fn send(sock: &mut TcpStream, msg: &InMsg) -> Result<()> {
    let bytes = bincode::serialize(msg)?;
    let len = (bytes.len() as u32).to_le_bytes();
    sock.write_all(&len).await?;
    sock.write_all(&bytes).await?;
    Ok(())
}


