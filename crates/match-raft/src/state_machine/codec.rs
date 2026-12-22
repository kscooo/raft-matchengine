use std::collections::BTreeMap;
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::sync::Arc;

use match_core::{ContractId, ContractRules, OrderBookSnapshot, SnapshotOrder};
use roaring::RoaringTreemap;
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use super::{Batch, StateMachineSnapshot};
use crate::{GroupId, invalid};

const MAGIC: &[u8] = b"MATCH-SM\x03";
const BLOCK: usize = 1024;
const ROW: usize = 56;
const BUFFER: usize = 128 * 1024;

#[derive(Serialize, Deserialize)]
struct Header {
    book_applied_index: u64,
    confirmed_watermark: u64,
    contracts: u32,
    batches: u64,
}

#[derive(Serialize, Deserialize)]
struct Book {
    contract_id: ContractId,
    rules: ContractRules,
    next_seq: u64,
    buckets: u32,
    orders: u32,
}

fn write_named(w: &mut impl Write, value: &impl Serialize) -> io::Result<()> {
    rmp_serde::encode::write_named(w, value).map_err(io::Error::other)
}

fn read_named<T: DeserializeOwned>(r: &mut impl Read) -> io::Result<T> {
    rmp_serde::from_read(r).map_err(invalid)
}

pub(super) fn encode(mut w: impl Write, snap: &StateMachineSnapshot) -> io::Result<()> {
    w.write_all(MAGIC)?;
    w.write_all(&snap.group_id.to_le_bytes())?;
    w.write_all(&snap.config_id)?;
    let mut encoder = zstd::Encoder::new(w, 1)?;
    encoder.include_checksum(true)?;
    let mut out = BufWriter::with_capacity(BUFFER, encoder);
    let header = Header {
        book_applied_index: snap.book_applied_index,
        confirmed_watermark: snap.confirmed_watermark,
        contracts: snap.books.len().try_into().map_err(invalid)?,
        batches: snap.pending.len() as u64,
    };
    write_named(&mut out, &header)?;
    let mut rows = Vec::with_capacity(BLOCK * ROW);
    let mut columns = vec![0; BLOCK * ROW];
    for b in snap.books.values() {
        let book = Book {
            contract_id: b.contract_id,
            rules: b.rules,
            next_seq: b.next_seq,
            buckets: b.recent.len().try_into().map_err(invalid)?,
            orders: b.orders.len().try_into().map_err(invalid)?,
        };
        write_named(&mut out, &book)?;
        for (&minute, ids) in &b.recent {
            out.write_all(&minute.to_le_bytes())?;
            out.write_all(&(ids.serialized_size() as u64).to_le_bytes())?;
            ids.serialize_into(&mut out)?;
        }
        for block in b.orders.chunks(BLOCK) {
            rows.clear();
            for order in block {
                bincode::serialize_into(&mut rows, order).map_err(io::Error::other)?;
            }
            if rows.len() != ROW * block.len() {
                return Err(invalid("incompatible V3 order layout"));
            }
            let shuffled = &mut columns[..rows.len()];
            for (i, column) in shuffled.chunks_exact_mut(block.len()).enumerate() {
                for (dst, row) in column.iter_mut().zip(rows.as_chunks::<ROW>().0) {
                    *dst = row[i];
                }
            }
            out.write_all(shuffled)?;
        }
    }
    for batch in &snap.pending {
        write_named(&mut out, batch)?;
    }
    out.into_inner().map_err(|e| e.into_error())?.finish()?;
    Ok(())
}

pub(super) fn check_header(data: &[u8], group: GroupId, config: [u8; 32]) -> io::Result<&[u8]> {
    let mut body = data
        .strip_prefix(MAGIC)
        .ok_or_else(|| invalid("unsupported snapshot format"))?;
    let actual: (GroupId, [u8; 32]) = bincode::deserialize_from(&mut body).map_err(invalid)?;
    if actual != (group, config) {
        return Err(invalid("wrong snapshot group or configuration"));
    }
    if body.is_empty() {
        return Err(invalid("missing snapshot body"));
    }
    Ok(body)
}

pub(super) fn decode(
    input: &[u8],
    group_id: GroupId,
    config_id: [u8; 32],
) -> io::Result<StateMachineSnapshot> {
    let body = check_header(input, group_id, config_id)?;
    let mut decoder = zstd::Decoder::with_buffer(body)?.single_frame();
    decoder.window_log_max(23)?;
    let mut r = BufReader::with_capacity(BUFFER, decoder);
    let header: Header = read_named(&mut r)?;
    let mut rows = vec![0; BLOCK * ROW];
    let mut columns = vec![0; BLOCK * ROW];
    let mut books = BTreeMap::new();
    for _ in 0..header.contracts {
        let b: Book = read_named(&mut r)?;
        let mut recent = BTreeMap::new();
        for _ in 0..b.buckets {
            let mut pair = [0; 16];
            r.read_exact(&mut pair)?;
            let (minute, size): (u64, u64) = bincode::deserialize(&pair).map_err(invalid)?;
            let mut bytes = (&mut r).take(size);
            let ids = RoaringTreemap::deserialize_from(&mut bytes)?;
            if bytes.limit() != 0 || recent.insert(minute, Arc::new(ids)).is_some() {
                return Err(invalid("invalid snapshot deduplication bucket"));
            }
        }
        let total = b.orders as usize;
        let mut orders = Vec::with_capacity(total.min(BLOCK));
        while orders.len() < total {
            let n = (total - orders.len()).min(BLOCK);
            let shuffled = &mut columns[..n * ROW];
            r.read_exact(shuffled)?;
            let block = rows[..n * ROW].as_chunks_mut::<ROW>().0;
            for (i, column) in shuffled.chunks_exact(n).enumerate() {
                for (&src, row) in column.iter().zip(&mut *block) {
                    row[i] = src;
                }
            }
            for row in block {
                let order: SnapshotOrder = bincode::deserialize(row).map_err(invalid)?;
                orders.push(order);
            }
        }
        let book = OrderBookSnapshot {
            contract_id: b.contract_id,
            rules: b.rules,
            next_seq: b.next_seq,
            recent,
            orders,
        };
        if books.insert(b.contract_id, book).is_some() {
            return Err(invalid("duplicate snapshot contract"));
        }
    }
    let mut pending = Vec::<Batch>::new();
    for _ in 0..header.batches {
        pending.push(read_named(&mut r)?);
    }
    if !r.fill_buf()?.is_empty() || !r.into_inner().finish().is_empty() {
        return Err(invalid("trailing V3 snapshot bytes"));
    }
    Ok(StateMachineSnapshot {
        group_id,
        config_id,
        books,
        book_applied_index: header.book_applied_index,
        confirmed_watermark: header.confirmed_watermark,
        pending,
    })
}
