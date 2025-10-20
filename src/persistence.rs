use anyhow::{anyhow, Result};
use serde::{de::DeserializeOwned, Serialize};
use std::{
    fs::{File, OpenOptions},
    io::{self, Read, Write},
    path::{Path, PathBuf},
};
use once_cell::sync::OnceCell;
use std::sync::Arc;
use parking_lot::Mutex;
use byteorder::{BigEndian, ReadBytesExt, WriteBytesExt};

pub struct Wal { file: File }

impl Wal {
    pub fn open(path: PathBuf) -> Result<Self> {
        let file = OpenOptions::new().create(true).append(true).read(true).open(path)?;
        Ok(Self { file })
    }
    pub fn create_with_header(dir: &Path, snapshot_seq: u64) -> Result<Self> {
        std::fs::create_dir_all(dir)?;
        let ts = chrono::Utc::now().format("%Y%m%d_%H%M%S");
        let path = dir.join(format!("{:06}_{}.wal", snapshot_seq, ts));
        let mut file = OpenOptions::new().create(true).append(true).read(true).open(path)?;
        // header: magic, version, snapshot_seq
        file.write_all(b"ATS\0")?;
        file.write_u16::<BigEndian>(1)?;
        file.write_u64::<BigEndian>(snapshot_seq)?;
        file.flush()?;
        Ok(Self { file })
    }
    pub fn append_framed(&mut self, kind: u8, payload: &[u8]) -> Result<()> {
        let len = (1 + payload.len()) as u32; // kind + payload
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&[kind]);
        hasher.update(payload);
        let crc = hasher.finalize();
        self.file.write_u32::<BigEndian>(len)?;
        self.file.write_all(&[kind])?;
        self.file.write_all(payload)?;
        self.file.write_u32::<BigEndian>(crc)?;
        self.file.flush()?;
        Ok(())
    }
}

pub fn save_snapshot<T: Serialize>(path: PathBuf, state: &T) -> Result<()> {
    let bytes = bincode::serialize(state)?;
    let mut f = OpenOptions::new().create(true).write(true).truncate(true).open(path)?;
    f.write_all(&bytes)?;
    f.flush()?;
    Ok(())
}

pub fn load_snapshot<T: DeserializeOwned>(path: PathBuf) -> Result<T> {
    let mut f = OpenOptions::new().read(true).open(path)?;
    let mut bytes = vec![];
    f.read_to_end(&mut bytes)?;
    Ok(bincode::deserialize(&bytes)?)
}

pub fn read_wal_records<T: DeserializeOwned>(path: &Path) -> Result<Vec<T>> {
    let mut f = OpenOptions::new().read(true).open(path)?;
    // read header if present
    let mut magic = [0u8;4];
    if f.read_exact(&mut magic).is_ok() {
        if &magic != b"ATS\0" {
            return Err(anyhow!("bad wal magic"));
        }
        let _ver = f.read_u16::<BigEndian>()?;
        let _seq = f.read_u64::<BigEndian>()?;
    } else {
        // no header; assume empty
        return Ok(vec![]);
    }
    let mut records = Vec::new();
    loop {
        match f.read_u32::<BigEndian>() {
            Ok(len) => {
                let len = len as usize;
                let mut buf = vec![0u8; len];
                if let Err(e) = f.read_exact(&mut buf) {
                    if e.kind() == io::ErrorKind::UnexpectedEof { break; } else { return Err(e.into()); }
                }
                let kind = buf[0];
                let payload = &buf[1..];
                let crc_read = match f.read_u32::<BigEndian>() { Ok(c) => c, Err(e) => { if e.kind()==io::ErrorKind::UnexpectedEof { break; } else { return Err(e.into()); } } };
                let mut h = crc32fast::Hasher::new();
                h.update(&[kind]); h.update(payload);
                if h.finalize() != crc_read { return Err(anyhow!("wal crc mismatch")); }
                let rec: T = bincode::deserialize(payload)?;
                records.push(rec);
            }
            Err(e) => {
                if e.kind() == io::ErrorKind::UnexpectedEof { break; }
                else { return Err(e.into()); }
            }
        }
    }
    Ok(records)
}

pub fn find_latest_snapshot(snap_dir: &Path) -> Option<(PathBuf, u64)> {
    let mut best: Option<(PathBuf, u64)> = None;
    if let Ok(rd) = std::fs::read_dir(snap_dir) {
        for e in rd.flatten() {
            let p = e.path();
            if let Some(name) = p.file_name().and_then(|n| n.to_str()) {
                if name.starts_with("snap_") && name.ends_with(".bin") {
                    let seq_str = &name[5..name.len()-4];
                    if let Ok(seq) = seq_str.parse::<u64>() {
                        if best.as_ref().map(|(_, s)| seq > *s).unwrap_or(true) {
                            best = Some((p.clone(), seq));
                        }
                    }
                }
            }
        }
    }
    best
}

pub fn save_snapshot_seq<T: Serialize>(snap_dir: &Path, state: &T) -> Result<u64> {
    std::fs::create_dir_all(snap_dir).ok();
    let next_seq = find_latest_snapshot(snap_dir).map(|(_, s)| s + 1).unwrap_or(1);
    let path = snap_dir.join(format!("snap_{:06}.bin", next_seq));
    save_snapshot(path, state)?;
    Ok(next_seq)
}

static GLOBAL_WAL: OnceCell<Arc<Mutex<Wal>>> = OnceCell::new();

pub fn set_global_wal(wal: Arc<Mutex<Wal>>) {
    let _ = GLOBAL_WAL.set(wal);
}

pub fn rotate_wal(next_seq: u64) -> Result<()> {
    if let Some(w) = GLOBAL_WAL.get() {
        let mut guard = w.lock();
        *guard = Wal::create_with_header(Path::new("data/wal"), next_seq)?;
        Ok(())
    } else {
        Err(anyhow!("global WAL not set"))
    }
}

pub fn current_wal_path() -> Option<String> {
    // We don't store the path; this is a placeholder for future improvement
    None
}


