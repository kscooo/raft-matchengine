use std::collections::BTreeMap;
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::sync::Arc;

use bincode::{deserialize, deserialize_from, serialize_into, serialized_size};
use match_core::{ContractId, ContractRules, OrderBookSnapshot, SnapshotOrder};
use roaring::RoaringTreemap;
use serde::{Deserialize, Serialize};

use super::{DownstreamBatch, State};
use crate::invalid;

const BLOCK: usize = 1024;
const ROW: usize = 56;

#[derive(Serialize, Deserialize)]
struct Book {
    contract_id: ContractId,
    rules: ContractRules,
    delisted: bool,
    next_seq: u64,
    next_public_seq: u64,
    timestamp_ns: u64,
    buckets: u32,
    orders: u32,
}

pub(super) fn encode(out: &mut Vec<u8>, state: &State) -> io::Result<()> {
    let mut out = BufWriter::new(zstd::Encoder::new(out, 1)?);
    let counts = (state.books.len() as u32, state.pending.len() as u64);
    serialize_into(&mut out, &counts).map_err(invalid)?;
    let mut rows = Vec::with_capacity(BLOCK * ROW);
    let mut columns = vec![0; BLOCK * ROW];
    for b in state.books.values() {
        let book = Book {
            contract_id: b.contract_id,
            rules: b.rules.clone(),
            delisted: b.delisted,
            next_seq: b.next_seq,
            next_public_seq: b.next_public_seq,
            timestamp_ns: b.timestamp_ns,
            buckets: b.recent.len().try_into().map_err(invalid)?,
            orders: b.orders.len().try_into().map_err(invalid)?,
        };
        serialize_into(&mut out, &book).map_err(invalid)?;
        for (&minute, ids) in &b.recent {
            serialize_into(&mut out, &(minute, ids.serialized_size() as u64)).map_err(invalid)?;
            ids.serialize_into(&mut out)?;
        }
        for block in b.orders.chunks(BLOCK) {
            rows.clear();
            for order in block {
                debug_assert_eq!(serialized_size(order).ok(), Some(ROW as u64));
                serialize_into(&mut rows, order).map_err(invalid)?;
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
    for batch in &state.pending {
        serialize_into(&mut out, batch).map_err(invalid)?;
    }
    out.into_inner().map_err(|e| e.into_error())?.finish()?;
    Ok(())
}

pub(super) fn decode(body: &[u8]) -> io::Result<State> {
    let mut r = BufReader::new(zstd::Decoder::with_buffer(body)?);
    let (contracts, batches): (u32, u64) = deserialize_from(&mut r).map_err(invalid)?;
    let mut rows = vec![0; BLOCK * ROW];
    let mut columns = vec![0; BLOCK * ROW];
    let mut books = BTreeMap::new();
    for _ in 0..contracts {
        let b: Book = deserialize_from(&mut r).map_err(invalid)?;
        let mut recent = BTreeMap::new();
        for _ in 0..b.buckets {
            let (minute, size): (u64, u64) = deserialize_from(&mut r).map_err(invalid)?;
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
                let order: SnapshotOrder = deserialize(row).map_err(invalid)?;
                orders.push(order);
            }
        }
        let book = OrderBookSnapshot {
            contract_id: b.contract_id,
            rules: b.rules,
            delisted: b.delisted,
            next_seq: b.next_seq,
            next_public_seq: b.next_public_seq,
            timestamp_ns: b.timestamp_ns,
            recent,
            orders,
        };
        if books.insert(b.contract_id, book).is_some() {
            return Err(invalid("duplicate snapshot contract"));
        }
    }
    let mut pending = Vec::<DownstreamBatch>::new();
    for _ in 0..batches {
        pending.push(deserialize_from(&mut r).map_err(invalid)?);
    }
    if !r.fill_buf()?.is_empty() {
        return Err(invalid("trailing snapshot bytes"));
    }
    Ok(State { books, pending })
}
