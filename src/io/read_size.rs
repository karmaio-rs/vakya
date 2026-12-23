//! How many bytes the next read should make room for.

/// The smallest read, and the first one of a connection. It holds nearly every
/// head.
const FIRST: usize = 4 * 1024;

/// The first read of a body that is known to be at least this long.
const BODY: usize = 64 * 1024;

/// Sizes reads by how much the earlier ones brought.
///
/// A large read costs address space until data arrives, so growing is cheap and
/// quick. Shrinking takes two small reads in a row, because a single one often
/// is just the end of a burst.
///
/// What it learned holds for the whole connection, because peers tend to send
/// messages of similar size. A body that arrives with its head saves a read.
#[derive(Debug)]
pub(crate) struct ReadSize {
    next: usize,
    trend: Trend,
    max: usize,
    /// The largest read for a head. An idle connection holds that much.
    max_head: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Trend {
    Steady,
    /// The last read would have fit into half of its space.
    Shrinking,
}

impl ReadSize {
    pub(crate) fn new(max: usize, max_head: usize) -> Self {
        Self {
            next: FIRST.min(max),
            trend: Trend::Steady,
            max,
            max_head,
        }
    }

    /// The space for the next read of a head, and of what comes with it.
    pub(crate) fn head(&self) -> usize {
        self.next.min(self.max_head)
    }

    /// The space for the next read of a body. `remaining` is what is left of one
    /// whose length is known.
    pub(crate) fn body(&self, remaining: Option<u64>) -> usize {
        let Some(remaining) = remaining else {
            return self.next;
        };
        let remaining = usize::try_from(remaining).unwrap_or(usize::MAX);
        // Ending where the body ends keeps the next message out of its buffer.
        // Below the first size that is not worth another read.
        self.next.max(BODY).min(remaining).max(FIRST).min(self.max)
    }

    /// Learns from a read of `count` bytes into `space`.
    pub(crate) fn observe(&mut self, count: usize, space: usize) {
        if count >= space {
            // A read that was made smaller on purpose says nothing about more.
            if space >= self.next {
                self.next = space.saturating_mul(2).min(self.max);
            }
            self.trend = Trend::Steady;
        } else if count > self.next / 2 {
            self.trend = Trend::Steady;
        } else if self.trend == Trend::Steady {
            self.trend = Trend::Shrinking;
        } else {
            self.next = (self.next / 2).max(FIRST.min(self.max));
            self.trend = Trend::Steady;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_reads_double_up_to_the_maximum() {
        let mut size = ReadSize::new(30_000, 30_000);
        for expected in [4096, 8192, 16384, 30_000, 30_000] {
            assert_eq!(size.body(None), expected);
            size.observe(expected, expected);
        }
    }

    #[test]
    fn heads_profit_from_earlier_bodies_up_to_their_own_maximum() {
        let mut size = ReadSize::new(1 << 20, 32768);
        for expected in [4096, 8192, 16384, 32768] {
            assert_eq!(size.head(), expected);
            size.observe(expected, expected);
        }
        assert_eq!((size.head(), size.body(None)), (32768, 65536));
        // A full read of a head tells nothing about larger ones.
        size.observe(32768, 32768);
        assert_eq!((size.head(), size.body(None)), (32768, 65536));
        // Small messages bring it back.
        for _ in 0..8 {
            size.observe(100, size.head());
        }
        assert_eq!((size.head(), size.body(None)), (4096, 4096));
    }

    #[test]
    fn only_two_small_reads_in_a_row_shrink() {
        let mut size = ReadSize::new(1 << 20, 1 << 20);
        for _ in 0..3 {
            let space = size.body(None);
            size.observe(space, space);
        }
        assert_eq!(size.body(None), 32768);
        // A larger one in between starts the count again.
        for count in [100, 20_000, 100] {
            size.observe(count, 32768);
            assert_eq!(size.body(None), 32768);
        }
        size.observe(100, 32768);
        assert_eq!(size.body(None), 16384);
        for _ in 0..20 {
            size.observe(1, size.body(None));
        }
        assert_eq!(size.body(None), 4096);
    }

    #[test]
    fn known_lengths_start_large_and_end_with_the_body() {
        let mut size = ReadSize::new(256 * 1024, 256 * 1024);
        for (remaining, expected) in [(10, 4096), (5000, 5000), (100_000, 65536), (u64::MAX, 65536)] {
            assert_eq!(size.body(Some(remaining)), expected);
        }
        size.observe(65536, 65536);
        assert_eq!(size.body(Some(u64::MAX)), 128 * 1024);
        assert_eq!(size.body(Some(5000)), 5000);
        // The full last read of a body is no reason to grow.
        size.observe(5000, 5000);
        assert_eq!(size.body(None), 128 * 1024);

        let small = ReadSize::new(1000, 1000);
        assert_eq!((small.body(None), small.body(Some(100_000))), (1000, 1000));
    }
}
