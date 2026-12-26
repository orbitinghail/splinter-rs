use std::any::Any;

use bitvec::{
    domain::Domain,
    index::BitIdx,
    mem::{BitRegister, bits_of},
    order::{BitOrder, Lsb0},
    slice::BitSlice,
    store::BitStore,
};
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

#[inline(always)]
fn order_is_lsb0<R: BitRegister, O: BitOrder>() -> bool {
    let bits = bits_of::<R>() as u8;
    (0..bits).all(|index| {
        BitIdx::<R>::new(index).is_ok_and(|bit_idx| O::at::<R>(bit_idx).into_inner() == index)
    })
}

#[inline(always)]
fn order_is_msb0<R: BitRegister, O: BitOrder>() -> bool {
    let bits = bits_of::<R>() as u8;
    let max_index = bits - 1;
    (0..bits).all(|index| {
        BitIdx::<R>::new(index)
            .is_ok_and(|bit_idx| O::at::<R>(bit_idx).into_inner() == max_index - index)
    })
}

// `BitRegister` exposes `funty::Integral::count_ones` as a supertrait, but `funty` is not a
// direct dependency. Monomorphization constant-folds these checks into direct `count_ones()`.
#[inline(always)]
fn register_count_ones<R: BitRegister + BitStore>(value: R) -> usize {
    let any: &dyn Any = &value;
    if let Some(&v) = any.downcast_ref::<u64>() {
        v.count_ones() as usize
    } else if let Some(&v) = any.downcast_ref::<usize>() {
        v.count_ones() as usize
    } else if let Some(&v) = any.downcast_ref::<u32>() {
        v.count_ones() as usize
    } else if let Some(&v) = any.downcast_ref::<u16>() {
        v.count_ones() as usize
    } else if let Some(&v) = any.downcast_ref::<u8>() {
        v.count_ones() as usize
    } else {
        BitSlice::<R, Lsb0>::from_element(&value).count_ones()
    }
}

#[inline]
fn count_slice_runs_scalar<T: BitStore, O: BitOrder>(
    bits: &BitSlice<T, O>,
    prev: &mut bool,
) -> usize {
    let mut runs = 0;
    let mut last = *prev;
    for bit in bits.iter().by_vals() {
        runs += usize::from(bit && !last);
        last = bit;
    }
    *prev = last;
    runs
}

/// Counts the number of runs present in `bitmap`.
pub fn count_bitmap_runs<T, O>(bitmap: &BitSlice<T, O>) -> usize
where
    T: BitStore,
    O: BitOrder,
{
    if bitmap.is_empty() {
        return 0;
    }

    let is_lsb0 = order_is_lsb0::<T::Mem, O>();
    let is_msb0 = !is_lsb0 && order_is_msb0::<T::Mem, O>();

    if let (true, Domain::Region { head, body, tail }) = (is_lsb0 || is_msb0, bitmap.domain()) {
        let word_bits = bits_of::<T::Mem>();
        let head_len = head.map_or(0, |part| {
            usize::from(part.tail().into_inner()) - usize::from(part.head().into_inner())
        });
        let body_bits = body.len() * word_bits;

        let mut prev = false;
        let mut runs = count_slice_runs_scalar(&bitmap[..head_len], &mut prev);

        let shift = word_bits - 1;
        let one = Lsb0::select::<T::Mem>(BitIdx::MIN).into_inner();
        let zero = T::Mem::ZERO;

        if is_lsb0 {
            let mut prev_word = if prev { one << shift } else { zero };
            for elem in body {
                let word = elem.load_value();
                let prev_bits: T::Mem = (word << 1usize) | (prev_word >> shift);
                let starts: T::Mem = word & !prev_bits;
                runs += register_count_ones(starts);
                prev_word = word;
            }
            prev = (prev_word >> shift) != zero;
        } else {
            let mut prev_word = if prev { one } else { zero };
            for elem in body {
                let word = elem.load_value();
                let prev_bits: T::Mem = (word >> 1usize) | ((prev_word & one) << shift);
                let starts: T::Mem = word & !prev_bits;
                runs += register_count_ones(starts);
                prev_word = word;
            }
            prev = (prev_word & one) != zero;
        }

        if tail.is_some() {
            runs += count_slice_runs_scalar(&bitmap[head_len + body_bits..], &mut prev);
        }
        return runs;
    }

    let mut prev = false;
    count_slice_runs_scalar(bitmap, &mut prev)
}

#[cfg(test)]
mod tests {
    use bitvec::{
        boxed::BitBox,
        order::{Lsb0, Msb0},
        view::BitView,
    };
    use itertools::enumerate;

    use super::*;

    fn reference_count_bitmap_runs<T: BitStore, O: BitOrder>(bitmap: &BitSlice<T, O>) -> usize {
        if bitmap.is_empty() {
            return 0;
        }
        let shifted = &bitmap[1..];
        let transitions = !BitBox::from_bitslice(bitmap) & shifted;
        transitions.count_ones() + usize::from(bitmap[0])
    }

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
            assert_eq!(
                count_bitmap_runs(bitmap),
                expected,
                "case {i} failed: {bitmap:b}"
            );
        }
    }

    #[test]
    fn test_count_bitmap_runs_subslice_parity() {
        let words: [u64; 4] = [
            0x8000_0000_0000_0001,
            0xFFFF_FFFF_8000_0003,
            0xAAAA_5555_0F0F_F0F0,
            0x0000_0000_0000_0000,
        ];
        let lsb = words.view_bits::<Lsb0>();
        let msb = words.view_bits::<Msb0>();
        assert_eq!(count_bitmap_runs(&lsb[0..0]), 0);
        assert_eq!(count_bitmap_runs(&msb[0..0]), 0);

        for start in [0, 1, 7, 63, 64, 65, 127, 128, 191] {
            for end in [start, start + 1, start + 5, 64, 128, 130, 192, 255, 256] {
                if end <= lsb.len() && start <= end {
                    assert_eq!(
                        count_bitmap_runs(&lsb[start..end]),
                        reference_count_bitmap_runs(&lsb[start..end]),
                        "Lsb0 mismatch for {start}..{end}"
                    );
                    assert_eq!(
                        count_bitmap_runs(&msb[start..end]),
                        reference_count_bitmap_runs(&msb[start..end]),
                        "Msb0 mismatch for {start}..{end}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_count_bitmap_runs_word_widths_and_orders() {
        let bytes: [u8; 8] = [0x81, 0xFF, 0x00, 0xAA, 0x55, 0x0F, 0xF0, 0x01];
        let u16s: [u16; 4] = [0x8001, 0xFFFF, 0xAA55, 0x0FF0];
        let u32s: [u32; 4] = [0x8000_0001, 0xFFFF_8003, 0xAAAA_5555, 0x0000_0001];
        let usizes: [usize; 3] = [usize::MAX, 0, usize::MAX ^ (usize::MAX >> 1) | 1];

        fn check_all_subslices<T: BitStore, O: BitOrder>(bits: &BitSlice<T, O>) {
            let len = bits.len();
            let step = (len / 7).max(1);
            for start in (0..=len).step_by(step) {
                for end in (start..=len).step_by(step) {
                    assert_eq!(
                        count_bitmap_runs(&bits[start..end]),
                        reference_count_bitmap_runs(&bits[start..end]),
                        "mismatch for {start}..{end} (len {len})"
                    );
                }
            }
        }

        check_all_subslices(bytes.view_bits::<Lsb0>());
        check_all_subslices(bytes.view_bits::<Msb0>());
        check_all_subslices(bytes.view_bits::<bitvec::order::LocalBits>());
        check_all_subslices(u16s.view_bits::<Lsb0>());
        check_all_subslices(u16s.view_bits::<Msb0>());
        check_all_subslices(u32s.view_bits::<Lsb0>());
        check_all_subslices(u32s.view_bits::<Msb0>());
        check_all_subslices(usizes.view_bits::<Lsb0>());
        check_all_subslices(usizes.view_bits::<Msb0>());
    }
}
