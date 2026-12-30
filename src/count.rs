use num::{PrimInt, traits::ConstOne};

/// Counts the number of unique values present in `iter`. Requires that the
/// iterator is sorted.
#[track_caller]
pub fn count_unique_sorted<I, T>(iter: I) -> usize
where
    I: IntoIterator<Item = T>,
    T: PrimInt,
{
    let mut iter = iter.into_iter().peekable();
    let mut count = 0;
    let mut max = T::zero();
    while let Some(curr) = iter.next() {
        debug_assert!(curr >= max, "values must be sorted");
        max = curr;

        count += 1;
        while iter.peek() == Some(&curr) {
            iter.next();
        }
    }
    count
}

/// Counts the number of runs present in `iter`. Requires that the
/// iterator is sorted and unique
pub fn count_runs_sorted<I, T>(iter: I) -> usize
where
    I: IntoIterator<Item = T>,
    T: PrimInt + ConstOne,
{
    let mut iter = iter.into_iter().peekable();
    let mut count = 0;
    let mut last = None;

    while let Some(mut curr) = iter.next() {
        debug_assert!(
            Some(curr) > last.replace(curr),
            "values must be sorted and unique"
        );

        count += 1;
        curr = curr.saturating_add(T::ONE);
        while iter.peek() == Some(&curr) {
            curr = curr.saturating_add(T::ONE);
            iter.next();
        }
    }

    count
}

/// Counts the number of runs of consecutive set bits in `words`, where the least
/// significant bit of `words[0]` is the first bit.
pub fn count_bitmap_runs(words: &[u64]) -> usize {
    let mut runs = 0;
    let mut last_bit = 0;
    for &word in words {
        // a run starts at every set bit whose preceding bit is unset
        let preceding_bits = (word << 1) | last_bit;
        runs += (word & !preceding_bits).count_ones() as usize;
        last_bit = word >> 63;
    }
    runs
}

#[cfg(test)]
mod tests {
    use bitvec::{
        order::{Lsb0, Msb0},
        slice::BitSlice,
        vec::BitVec,
        view::BitView,
    };
    use hegel::generators;
    use itertools::enumerate;

    use super::*;

    #[test]
    fn test_count_unique_sorted() {
        assert_eq!(count_unique_sorted(Vec::<u32>::new()), 0);
        assert_eq!(count_unique_sorted(vec![1]), 1);
        assert_eq!(count_unique_sorted(vec![1, 1, 1]), 1);
        assert_eq!(count_unique_sorted(vec![1, 2, 3]), 3);
        assert_eq!(count_unique_sorted(vec![1, 1, 2, 2, 3, 3]), 3);
        assert_eq!(count_unique_sorted(vec![1, 2, 2, 2, 3, 4, 4]), 4);
    }

    #[test]
    #[should_panic]
    fn test_count_unique_sorted_panic() {
        count_unique_sorted(vec![1, 2, 1]);
    }

    #[test]
    fn test_count_runs_sorted() {
        let cases = [
            (vec![], 0),
            (vec![1], 1),
            (vec![1, 2], 1),
            (vec![1, 2, 4], 2),
            (vec![1, 2, 5, 7], 3),
            (vec![2, 3, 4, 5], 1),
        ];

        for (input, expected) in cases {
            assert_eq!(count_runs_sorted(input.clone()), expected, "{input:?}");
        }
    }

    #[test]
    #[should_panic]
    fn test_count_runs_sorted_panic() {
        count_runs_sorted([1, 2, 1]);
    }

    #[test]
    fn test_count_bitmap_runs() {
        let cases = [
            (vec![0b00000000_00000000], 0),
            (vec![0b00000000_00000001], 1),
            (vec![0b00000000_00000010], 1),
            (vec![0b00000000_00000011], 1),
            (vec![0b10000000_00000000], 1),
            (vec![0b10000000_00000000], 1),
            (vec![0b01000000_00000000], 1),
            (vec![0b00000001_00000001], 2),
            (vec![0b10000000_10000000], 2),
            (vec![0b10000001_10000000], 2),
            (vec![0b00000001_10000000], 1),
            (vec![0b00000001_10000001], 2),
            (vec![0b11111111_11111111], 1),
            (vec![0b11110000_11111111], 2),
            (vec![0b11110111_11111111], 2),
            (vec![0b10101010_10101010], 8),
            (vec![0b01010101_01010101], 8),
            (vec![0b11011011_01101101], 6),
            (vec![0b11101110_11101110], 4),
            ([0b10101010_10101010].repeat(128), 128 * 8),
            ([0b01010101_01010101].repeat(128), 128 * 8),
            ([0b10000000_00000001].repeat(128), 128 + 1),
            ([0b10000000_10000001].repeat(128), 128 + 1 + 128),
            ([0b11111111_11111111].repeat(128), 1),
            ([0b00000000_00000000].repeat(128), 0),
        ];
        for (i, (bits, expected)) in enumerate(cases) {
            let bitmap: &BitSlice<u16, Msb0> = bits.view_bits::<Msb0>();
            println!("testing case {i}: {bitmap:b}");
            let mut words: BitVec<u64, Lsb0> = bitmap.iter().by_vals().collect();
            words.set_uninitialized(false);
            assert_eq!(
                count_bitmap_runs(words.as_raw_slice()),
                expected,
                "case {i} failed: {bitmap:b}"
            );
        }
    }

    #[test]
    fn test_count_bitmap_runs_word_boundaries() {
        let cases: &[(&[u64], usize)] = &[
            (&[], 0),
            (&[0], 0),
            (&[1], 1),
            (&[1 << 63], 1),
            (&[0b1101_1011], 3),
            (&[u64::MAX], 1),
            (&[0xAAAA_AAAA_AAAA_AAAA], 32),
            (&[0x5555_5555_5555_5555], 32),
            // runs touching a word boundary
            (&[1 << 63, 1], 1),
            (&[1 << 63, 0b10], 2),
            (&[1 << 62, 1], 2),
            (&[1 << 63, 0, 1], 2),
            (&[u64::MAX, u64::MAX, u64::MAX], 1),
        ];
        for (words, expected) in cases {
            assert_eq!(count_bitmap_runs(words), *expected, "words: {words:x?}");
        }
    }

    #[hegel::test]
    fn test_count_bitmap_runs_matches_sorted(tc: hegel::TestCase) {
        // bias towards empty and full words so that runs often span words
        let word = hegel::one_of!(
            generators::sampled_from(vec![0, u64::MAX]),
            generators::integers::<u64>()
        );
        let words = tc.draw(generators::vecs(word).max_size(16));
        let set_bits = BitSlice::<u64, Lsb0>::from_slice(&words).iter_ones();
        assert_eq!(count_bitmap_runs(&words), count_runs_sorted(set_bits));
    }
}
