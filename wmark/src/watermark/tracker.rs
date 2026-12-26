#[cfg(feature = "std")]
use std::collections::BTreeMap;

#[cfg(not(feature = "std"))]
use alloc::collections::BTreeMap;

const RING_BITS: u32 = 8;
const RING_CAP: usize = 1 << RING_BITS;
const RING_MASK: usize = RING_CAP - 1;
const RING_WORDS: usize = RING_CAP / 64;

/// Tracks pending counts per watermark index using a power-of-2 ring window
/// anchored at `base`, falling back to a `BTreeMap` only when active indices
/// span more than `RING_CAP` entries.
pub(super) struct PendingTracker {
  base: u64,
  ring_len: usize,
  present: [u64; RING_WORDS],
  counts: [i64; RING_CAP],
  overflow: BTreeMap<u64, i64>,
}

impl PendingTracker {
  #[inline]
  pub(super) fn new() -> Self {
    Self {
      base: 0,
      ring_len: 0,
      present: [0; RING_WORDS],
      counts: [0; RING_CAP],
      overflow: BTreeMap::new(),
    }
  }

  /// Applies a single `begin` (`done == false`) or `done` (`done == true`)
  /// event for `idx` (with caller-enforced `done_until <= idx`) and returns
  /// the updated `done_until` watermark.
  #[inline]
  pub(super) fn process_one(&mut self, idx: u64, done: bool, done_until: u64) -> u64 {
    if self.ring_len == 0 && self.overflow.is_empty() {
      if done {
        self.base = idx;
        return idx;
      }
      self.base = done_until;
      self.add_delta(idx, 1);
      return done_until;
    }

    if !done {
      self.add_delta(idx, 1);
      return done_until;
    }

    self.add_delta(idx, -1);
    self.drain(done_until)
  }

  #[inline]
  fn add_delta(&mut self, idx: u64, delta: i64) {
    let offset = idx - self.base;
    if offset < RING_CAP as u64 {
      let slot = (idx as usize) & RING_MASK;
      let word = slot >> 6;
      let bit = 1u64 << (slot & 63);
      if (self.present[word] & bit) == 0 {
        self.present[word] |= bit;
        self.counts[slot] = delta;
        self.ring_len += 1;
      } else {
        self.counts[slot] += delta;
      }
    } else {
      self
        .overflow
        .entry(idx)
        .and_modify(|v| *v += delta)
        .or_insert(delta);
    }
  }

  #[inline]
  fn min_ring_index(&self) -> u64 {
    let start_slot = (self.base as usize) & RING_MASK;
    let start_word = start_slot >> 6;
    let start_bit = start_slot & 63;

    let head = self.present[start_word] >> start_bit;
    if head != 0 {
      return self.base + head.trailing_zeros() as u64;
    }

    for k in 1..RING_WORDS {
      let w = self.present[(start_word + k) & (RING_WORDS - 1)];
      if w != 0 {
        let offset = (k << 6) - start_bit + w.trailing_zeros() as usize;
        return self.base + offset as u64;
      }
    }

    // Wrap-around lower bits of `start_word`.
    let tail = self.present[start_word] & ((1u64 << start_bit) - 1);
    debug_assert_ne!(tail, 0);
    let offset = RING_CAP - start_bit + tail.trailing_zeros() as usize;
    self.base + offset as u64
  }

  #[inline]
  fn drain(&mut self, mut until: u64) -> u64 {
    while self.ring_len > 0 {
      let min = self.min_ring_index();
      let slot = (min as usize) & RING_MASK;
      if self.counts[slot] > 0 {
        break;
      }
      self.present[slot >> 6] &= !(1u64 << (slot & 63));
      self.ring_len -= 1;
      until = min;
    }

    if self.ring_len == 0 && !self.overflow.is_empty() {
      while let Some((&min, &count)) = self.overflow.first_key_value() {
        if count > 0 {
          break;
        }
        self.overflow.pop_first();
        until = min;
      }
    }

    if until > self.base {
      self.base = until;
      while let Some((&k, _)) = self.overflow.first_key_value() {
        if k - self.base >= RING_CAP as u64 {
          break;
        }
        let (k, count) = self.overflow.pop_first().unwrap();
        let slot = (k as usize) & RING_MASK;
        self.present[slot >> 6] |= 1u64 << (slot & 63);
        self.counts[slot] = count;
        self.ring_len += 1;
      }
    }

    until
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  #[cfg(not(feature = "std"))]
  use alloc::collections::BinaryHeap;
  use core::cmp::Reverse;
  #[cfg(not(feature = "std"))]
  use hashbrown::HashMap;
  #[cfg(feature = "std")]
  use std::collections::{BinaryHeap, HashMap};

  struct RefTracker {
    indices: BinaryHeap<Reverse<u64>>,
    pending: HashMap<u64, i64>,
  }

  impl RefTracker {
    fn new() -> Self {
      Self {
        indices: BinaryHeap::new(),
        pending: HashMap::new(),
      }
    }

    fn process_one(&mut self, idx: u64, done: bool, done_until: u64) -> u64 {
      if !self.pending.contains_key(&idx) {
        self.indices.push(Reverse(idx));
      }
      let delta = if done { -1 } else { 1 };
      self
        .pending
        .entry(idx)
        .and_modify(|v| *v += delta)
        .or_insert(delta);

      let mut until = done_until;
      while !self.indices.is_empty() {
        let min = self.indices.peek().unwrap().0;
        if let Some(count) = self.pending.get(&min) {
          if *count > 0 {
            break;
          }
        }
        self.indices.pop();
        self.pending.remove(&min);
        until = min;
      }
      until
    }
  }

  #[test]
  fn test_tracker_matches_reference_edge_cases() {
    let mut fast = PendingTracker::new();
    let mut reference = RefTracker::new();
    let mut done_until = 0u64;

    // Interleaved in-order, out-of-order, duplicates, extra done, overflow beyond 256,
    // promotion back into the ring, and wraparound across 256-slot boundaries.
    let events: &[(u64, bool)] = &[
      (1, false),
      (2, false),
      (2, true),
      (1, true),
      // Gap > 256 -> overflow
      (300, false),
      (10, false),
      (520, false),
      (300, true),
      (10, true),
      (520, true),
      // Duplicate begin/done on same index
      (525, false),
      (525, false),
      (525, true),
      (525, true),
      // Extra done causing negative count
      (530, true),
      (530, false),
      (530, true),
      // Wrap across multiples of 64 and 256
      (700, false),
      (768, false),
      (955, false),
      (956, false),
      (768, true),
      (956, true),
      (700, true),
      (955, true),
      // Near u64::MAX boundary
      (u64::MAX - 2, false),
      (u64::MAX, false),
      (u64::MAX, true),
      (u64::MAX - 2, true),
    ];

    for &(idx, done) in events {
      let a = fast.process_one(idx, done, done_until);
      let b = reference.process_one(idx, done, done_until);
      assert_eq!(
        a, b,
        "mismatch at idx={idx}, done={done}, prev={done_until}"
      );
      done_until = a;
    }
  }

  #[test]
  fn test_tracker_matches_reference_randomized() {
    let mut fast = PendingTracker::new();
    let mut reference = RefTracker::new();
    let mut done_until = 0u64;
    let mut state = 0x9e37_79b9_7f4a_7c15u64;

    let mut next_u64 = || {
      state ^= state >> 12;
      state ^= state << 25;
      state ^= state >> 27;
      state.wrapping_mul(0x2545_f491_4f6c_dd1d)
    };

    for _ in 0..20_000 {
      let r = next_u64();
      // Mix tight window (ring hits) and wide jumps (overflow + promotion).
      let offset = if (r & 7) == 0 { r % 600 } else { r % 128 };
      let idx = done_until.saturating_add(offset);
      let done = ((r >> 16) & 1) != 0;
      let a = fast.process_one(idx, done, done_until);
      let b = reference.process_one(idx, done, done_until);
      assert_eq!(
        a, b,
        "mismatch at idx={idx}, done={done}, prev={done_until}"
      );
      done_until = a;
    }
  }
}
