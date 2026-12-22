use crate::types::{INVALID_SLOT, OrderId, Price, Qty, Side, SlotIdx, TimeInForce, UserId};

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
    pub user_slot: SlotIdx,
}

const _: () = assert!(std::mem::size_of::<OrderNode>() == 64);

impl OrderNode {
    const VACANT: Self = Self {
        order_id: 0,
        user_id: 0,
        price: 0,
        remaining: 0,
        original_qty: 0,
        timestamp_ns: 0,
        prev: INVALID_SLOT,
        next: INVALID_SLOT,
        side: Side::Bid,
        tif: TimeInForce::Gtc,
        user_slot: INVALID_SLOT,
    };
}

pub struct OrderPool {
    slots: Vec<OrderNode>,
    free_head: SlotIdx,
    active_count: usize,
    peak_count: usize,
    grow_count: u64,
}

impl OrderPool {
    pub fn with_capacity(capacity: usize) -> Self {
        let mut slots = vec![OrderNode::VACANT; capacity.max(1)];
        slots.clear();
        Self {
            slots,
            free_head: INVALID_SLOT,
            active_count: 0,
            peak_count: 0,
            grow_count: 0,
        }
    }

    pub fn active_count(&self) -> usize {
        self.active_count
    }

    pub fn peak_count(&self) -> usize {
        self.peak_count
    }

    pub fn grow_count(&self) -> u64 {
        self.grow_count
    }

    #[inline]
    pub(crate) fn alloc(&mut self, node: OrderNode) -> SlotIdx {
        self.active_count += 1;
        self.peak_count = self.peak_count.max(self.active_count);
        let slot = self.free_head;
        if slot != INVALID_SLOT {
            self.free_head = std::mem::replace(self.get_mut(slot), node).next;
            return slot;
        }
        if self.slots.len() == self.slots.capacity() {
            self.grow();
        }
        self.slots.push(node);
        self.slots.len() as SlotIdx - 1
    }

    #[cold]
    fn grow(&mut self) {
        let add = self.slots.len().max(1024);
        assert!(self.slots.len() + add < INVALID_SLOT as usize);
        self.slots.reserve(add);
        self.grow_count += 1;
    }

    #[inline]
    pub(crate) fn free(&mut self, slot: SlotIdx) {
        self.get_mut(slot).next = self.free_head;
        self.free_head = slot;
        self.active_count -= 1;
    }

    #[inline]
    pub(crate) fn get(&self, slot: SlotIdx) -> &OrderNode {
        &self.slots[slot as usize]
    }

    #[inline]
    pub(crate) fn get_mut(&mut self, slot: SlotIdx) -> &mut OrderNode {
        &mut self.slots[slot as usize]
    }

    pub(crate) fn queue(&self, head: SlotIdx) -> impl Iterator<Item = &OrderNode> {
        let at = |slot: SlotIdx| self.slots.get(slot as usize);
        std::iter::successors(at(head), move |node| at(node.next))
    }
}
