//! Histograms of what a unit's runs took besides time on a CPU: peak
//! memory, wall time, and what sending them moved. A histogram has
//! thousands of buckets, and a unit's runs fall in a few, so a unit's are
//! kept as the job table's file holds them, which skips empty buckets.

use anyhow::{Result, anyhow};
use hdrhistogram::{
    Histogram,
    serialization::{Deserializer, Serializer, V2Serializer},
};
use poolshark::local::LPooled;
use std::io::Read;

/// A unit's histograms are halved once it has this many runs, so its
/// peaks follow the crate as it grows.
pub const HALVE_AT: u64 = 256;

pub fn histogram(high: u64) -> Histogram<u32> {
    Histogram::new_with_bounds(1, high, 2).expect("histogram bounds")
}

pub fn median(h: &Histogram<u32>) -> Option<u64> {
    (!h.is_empty()).then(|| h.value_at_quantile(0.5))
}

/// `h` at half its count: half the count at or above each value, rounded
/// up, so every quantile stays where it was, to within one run, and the
/// highest value stays.
fn halved(h: &Histogram<u32>) -> Histogram<u32> {
    let mut half = Histogram::new_from(h);
    let mut above = h.len();
    for v in h.iter_recorded() {
        let rest = above - u64::from(v.count_at_value());
        let n = above.div_ceil(2) - rest.div_ceil(2);
        if n > 0 {
            half.record_n(v.value_iterated_to(), n as u32).expect("same bounds");
        }
        above = rest;
    }
    half
}

pub struct Hists {
    pub mem_kb: Histogram<u32>,
    pub wall_ms: Histogram<u32>,
    /// Of sent runs.
    pub copy_ms: Histogram<u32>,
    pub sent_kb: Histogram<u32>,
}

impl Hists {
    pub fn new() -> Self {
        Self {
            mem_kb: histogram(1 << 30),
            wall_ms: histogram(36_000_000),
            copy_ms: histogram(36_000_000),
            sent_kb: histogram(1 << 30),
        }
    }

    /// As `Packed::bytes` holds them.
    pub fn read(mut r: impl Read, de: &mut Deserializer) -> Result<Self> {
        let mut next = || de.deserialize(&mut r).map_err(|e| anyhow!("{e:?}"));
        Ok(Self { mem_kb: next()?, wall_ms: next()?, copy_ms: next()?, sent_kb: next()? })
    }

    /// Add a run, and if it was sent, the ms its files took and the kB it
    /// sent.
    pub fn record(&mut self, mem_kb: u64, wall_ms: u64, sent: Option<(u64, u64)>) {
        self.mem_kb.saturating_record(mem_kb.max(1));
        self.wall_ms.saturating_record(wall_ms.max(1));
        if let Some((copy_ms, sent_kb)) = sent {
            self.copy_ms.saturating_record(copy_ms.max(1));
            self.sent_kb.saturating_record(sent_kb.max(1));
        }
        if self.mem_kb.len() >= HALVE_AT {
            for h in [&mut self.mem_kb, &mut self.wall_ms, &mut self.copy_ms, &mut self.sent_kb] {
                *h = halved(h);
            }
        }
    }

    pub fn pack(&self) -> Packed {
        let mut ser = V2Serializer::new();
        let mut bytes: LPooled<Vec<u8>> = LPooled::take();
        for h in [&self.mem_kb, &self.wall_ms, &self.copy_ms, &self.sent_kb] {
            ser.serialize(h, &mut *bytes).expect("u32 counts always serialize");
        }
        Packed {
            bytes: Box::from(bytes.as_slice()),
            typical: Typical {
                mem_p90_kb: self.mem_kb.value_at_quantile(0.9),
                wall_ms: median(&self.wall_ms),
                copy_ms: median(&self.copy_ms),
                sent_kb: median(&self.sent_kb),
            },
        }
    }
}

/// What is read of a unit's histograms: the 90th percentile of its peaks,
/// and medians.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Typical {
    pub mem_p90_kb: u64,
    pub wall_ms: Option<u64>,
    pub copy_ms: Option<u64>,
    pub sent_kb: Option<u64>,
}

/// `Hists` serialized one after another, and what is read of them.
pub struct Packed {
    bytes: Box<[u8]>,
    typical: Typical,
}

impl Packed {
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn typical(&self) -> &Typical {
        &self.typical
    }

    pub fn update(&mut self, f: impl FnOnce(&mut Hists)) {
        let mut h = Hists::read(&*self.bytes, &mut Deserializer::new()).expect("packed by Hists::pack");
        f(&mut h);
        *self = h.pack();
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn packed_histograms_stay_as_the_same_runs_leave_unpacked_ones() {
        let mut plain = Hists::new();
        let mut packed = plain.pack();
        assert_eq!(packed.typical(), &Typical { mem_p90_kb: 0, wall_ms: None, copy_ms: None, sent_kb: None });
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        // Values of every size, past the bounds too, over several halvings.
        let mut value = || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 8) >> (x % 56)
        };
        for i in 0..4 * HALVE_AT {
            let (mem_kb, wall_ms) = (value(), value());
            let sent = (i % 3 == 0).then(|| (value(), value()));
            plain.record(mem_kb, wall_ms, sent);
            packed.update(|h| h.record(mem_kb, wall_ms, sent));
            let want = plain.pack();
            assert_eq!(packed.typical(), want.typical(), "run {i}");
            assert_eq!(packed.bytes(), want.bytes(), "run {i}");
        }
        assert!(plain.mem_kb.len() < HALVE_AT, "they were halved");
    }
}
