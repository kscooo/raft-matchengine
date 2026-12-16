//! Pre-allocated contiguous arena (`OrderPool`) for zero-allocation hot-path order storage.
//!
//! Each `OrderNode` is exactly 64 bytes (one x86 cache line) and stores 32-bit slot indices
//! (`prev`, `next`) forming an intrusive doubly-linked FIFO queue per price level without any
//! raw pointers or `unsafe` code.

use crate::types::{INVALID_SLOT, OrderId, Price, Qty, Side, SlotIdx, TimeInForce, UserId};

/// Single resting order node, packed to exactly 64 bytes (1 cache line).
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderNode {
    pub order_id: OrderId,
    pub user_id: UserId,
    pub price: Price,
    pub remaining: Qty,
    pub original_qty: Qty,
    pub timestamp_ns: u64,
    pub prev: SlotIdx,
    pub next: SlotIdx,
    pub side: Side,
    pub tif: TimeInForce,
    pub _pad: [u8; 6],
}

// Compile-time guarantee that OrderNode stays cache-line sized.
const _: () = assert!(std::mem::size_of::<OrderNode>() == 64);

impl OrderNode {
    #[inline]
    pub const fn empty_free(next_free: SlotIdx) -> Self {
        Self {
            order_id: 0,
            user_id: 0,
            price: 0,
            remaining: 0,
            original_qty: 0,
            timestamp_ns: 0,
            prev: INVALID_SLOT,
            next: next_free,
            side: Side::Bid,
            tif: TimeInForce::Gtc,
            _pad: [0; 6],
        }
    }
}

/// Contiguous pre-allocated pool of `OrderNode` slots backed by an intrusive free list.
#[derive(Debug, Clone)]
pub struct OrderPool {
    slots: Vec<OrderNode>,
    free_head: SlotIdx,
    active_count: usize,
    peak_count: usize,
    grow_count: u64,
}

impl OrderPool {
    /// Pre-allocate `initial_capacity` slots so steady-state matching performs zero heap allocations.
    pub fn with_capacity(initial_capacity: usize) -> Self {
        let cap = initial_capacity.max(1);
        let mut slots = Vec::with_capacity(cap);
        for i in 0..cap {
            let next_free = if i + 1 < cap {
                (i + 1) as SlotIdx
            } else {
                INVALID_SLOT
            };
            slots.push(OrderNode::empty_free(next_free));
        }
        Self {
            slots,
            free_head: 0,
            active_count: 0,
            peak_count: 0,
            grow_count: 0,
        }
    }

    #[inline]
    pub fn active_count(&self) -> usize {
        self.active_count
    }

    #[inline]
    pub fn peak_count(&self) -> usize {
        self.peak_count
    }

    #[inline]
    pub fn grow_count(&self) -> u64 {
        self.grow_count
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.slots.len()
    }

    /// Allocate a slot in O(1). Only grows the backing vector if all pre-allocated slots are full.
    #[inline]
    pub fn alloc(&mut self, node: OrderNode) -> SlotIdx {
        let idx = if self.free_head != INVALID_SLOT {
            let idx = self.free_head;
            self.free_head = self.slots[idx as usize].next;
            self.slots[idx as usize] = node;
            idx
        } else {
            self.grow_and_alloc(node)
        };
        self.active_count += 1;
        if self.active_count > self.peak_count {
            self.peak_count = self.active_count;
        }
        idx
    }

    #[cold]
    fn grow_and_alloc(&mut self, node: OrderNode) -> SlotIdx {
        let old_len = self.slots.len();
        let add = old_len.max(1024);
        assert!(
            old_len + add < INVALID_SLOT as usize,
            "OrderPool exceeded u32::MAX capacity"
        );
        self.slots.reserve(add);
        self.grow_count += 1;

        let new_idx = old_len as SlotIdx;
        self.slots.push(node);

        if add > 1 {
            self.free_head = (old_len + 1) as SlotIdx;
            for i in (old_len + 1)..(old_len + add) {
                let next_free = if i + 1 < old_len + add {
                    (i + 1) as SlotIdx
                } else {
                    INVALID_SLOT
                };
                self.slots.push(OrderNode::empty_free(next_free));
            }
        }
        new_idx
    }

    /// Return a slot to the free list in O(1) without touching the heap allocator.
    #[inline]
    pub fn free(&mut self, idx: SlotIdx) {
        debug_assert!(idx != INVALID_SLOT && (idx as usize) < self.slots.len());
        self.slots[idx as usize].next = self.free_head;
        self.slots[idx as usize].prev = INVALID_SLOT;
        self.free_head = idx;
        self.active_count -= 1;
    }

    #[inline]
    pub fn get(&self, idx: SlotIdx) -> &OrderNode {
        &self.slots[idx as usize]
    }

    #[inline]
    pub fn get_mut(&mut self, idx: SlotIdx) -> &mut OrderNode {
        &mut self.slots[idx as usize]
    }

    /// Reset all slots to free while keeping the allocated buffer intact.
    pub fn clear(&mut self) {
        let cap = self.slots.len();
        for (i, slot) in self.slots.iter_mut().enumerate() {
            let next_free = if i + 1 < cap {
                (i + 1) as SlotIdx
            } else {
                INVALID_SLOT
            };
            *slot = OrderNode::empty_free(next_free);
        }
        self.free_head = if cap > 0 { 0 } else { INVALID_SLOT };
        self.active_count = 0;
    }
}
