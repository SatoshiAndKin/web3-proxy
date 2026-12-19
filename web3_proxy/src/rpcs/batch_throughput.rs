use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

/// Service cost per usable reply, grouped by the physical packet width.
/// Widths use power-of-two upper bounds, so rare large packets do not
/// allocate state and one-call fallback exchanges have a separate estimate.
pub(super) struct BatchThroughput([AtomicU64; usize::BITS as usize + 1]);

impl Default for BatchThroughput {
    fn default() -> Self {
        Self(std::array::from_fn(|_| AtomicU64::new(0)))
    }
}

impl BatchThroughput {
    fn bucket(width: usize) -> usize {
        usize::BITS as usize - width.saturating_sub(1).leading_zeros() as usize
    }

    pub(super) fn observe(&self, sent: usize, usable: usize, elapsed: Duration) {
        if usable == 0 {
            return;
        }
        let ns = elapsed.as_nanos().div_ceil(usable as u128);
        // Keep the estimate positive and leave room for the weighted sum.
        let sample = ns.clamp(1, (u64::MAX / 8) as u128) as u64;
        let estimate = &self.0[Self::bucket(sent)];
        let _ = estimate.try_update(Relaxed, Relaxed, |previous| {
            Some(if previous == 0 {
                sample
            } else {
                (previous * 7 + sample).div_ceil(8)
            })
        });
    }

    pub(super) fn time_per_item(&self, width: usize) -> Option<Duration> {
        let ns = self.0[Self::bucket(width)].load(Relaxed);
        (ns != 0).then(|| Duration::from_nanos(ns))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn measures_useful_replies_at_each_packet_width() {
        let scores = BatchThroughput::default();
        scores.observe(2, 2, Duration::from_millis(2));
        scores.observe(100, 100, Duration::from_millis(40));
        assert_eq!(scores.time_per_item(2), Some(Duration::from_millis(1)));
        assert_eq!(scores.time_per_item(100), Some(Duration::from_micros(400)));
        assert_eq!(scores.time_per_item(8), None);

        scores.observe(8, 0, Duration::from_millis(2));
        assert_eq!(scores.time_per_item(8), None);
        scores.observe(8, 4, Duration::from_millis(4));
        assert_eq!(scores.time_per_item(8), Some(Duration::from_millis(1)));
    }
}
