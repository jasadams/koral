//! `DECIMAL` arithmetic and comparison: Flink's `DecimalDataUtils` over the unscaled `i128` that
//! an Arrow `Decimal128` holds (Flink holds a `DecimalData` as a `long` up to precision 18 and a
//! `BigDecimal` above; the values and results are the same).
//!
//! How the Java maps: `BigDecimal` is not ported; a value is its unscaled integer and its scale,
//! and the products and quotients that overflow 128 bits are computed in 256 bits (a `DECIMAL(38,
//! s)` times another has up to 76 digits). `DecimalData.fromBigDecimal` (round half up to the
//! target scale, then NULL when the digits exceed the precision) is [`round_to`].

use std::cmp::Ordering;

/// 10^n for n up to 38.
pub(crate) fn pow10(n: u32) -> u128 {
    10u128.pow(n)
}

/// `a * b` as a 256-bit number `(high, low)`.
fn wide_mul(a: u128, b: u128) -> (u128, u128) {
    let (a0, a1) = (a & u128::from(u64::MAX), a >> 64);
    let (b0, b1) = (b & u128::from(u64::MAX), b >> 64);
    let p00 = a0 * b0;
    let p01 = a0 * b1;
    let p10 = a1 * b0;
    let p11 = a1 * b1;
    let middle = (p00 >> 64) + (p01 & u128::from(u64::MAX)) + (p10 & u128::from(u64::MAX));
    let low = (p00 & u128::from(u64::MAX)) | (middle << 64);
    let high = p11 + (p01 >> 64) + (p10 >> 64) + (middle >> 64);
    (high, low)
}

/// Compares `a / 10^sa` with `b / 10^sb` exactly (`DecimalData.compareTo`, which is
/// `BigDecimal.compareTo`: the scales do not matter).
pub(crate) fn compare(a: i128, sa: i8, b: i128, sb: i8) -> Ordering {
    match (a.signum(), b.signum()) {
        (x, y) if x != y => return x.cmp(&y),
        (0, _) => return Ordering::Equal,
        _ => {}
    }
    let negative = a < 0;
    let (a, b) = (a.unsigned_abs(), b.unsigned_abs());
    // Bring both to the larger scale: the one with the smaller scale is multiplied up, in 256 bits.
    let magnitude = match sa.cmp(&sb) {
        Ordering::Equal => a.cmp(&b),
        Ordering::Less => wide_mul(a, pow10(u32::from((sb - sa) as u8))).cmp(&(0, b)),
        Ordering::Greater => (0, a).cmp(&wide_mul(b, pow10(u32::from((sa - sb) as u8)))),
    };
    if negative {
        magnitude.reverse()
    } else {
        magnitude
    }
}

/// `DecimalData.fromBigDecimal`'s rounding to a new scale: the value `unscaled / 10^from` as
/// `unscaled' / 10^to`, rounded half up (away from zero on a tie); `None` when the scaled value
/// does not fit 128 bits.
pub(crate) fn rescale(unscaled: i128, from: i8, to: i8) -> Option<i128> {
    match to.cmp(&from) {
        Ordering::Equal => Some(unscaled),
        Ordering::Greater => {
            unscaled.checked_mul(i128::try_from(pow10(u32::from((to - from) as u8))).ok()?)
        }
        Ordering::Less => {
            let divisor = pow10(u32::from((from - to) as u8)) as i128;
            let (quotient, remainder) = (unscaled / divisor, unscaled % divisor);
            // Half up: a remainder of at least half the divisor rounds away from zero.
            Some(if remainder.unsigned_abs() * 2 >= divisor as u128 {
                quotient + unscaled.signum()
            } else {
                quotient
            })
        }
    }
}

/// The scale both operands of a decimal comparison are cast to: the larger scale, unless the
/// larger integer part would then need more than 38 digits, when the scale gives way (Flink
/// compares after casting both operands to the common type of Calcite's `leastRestrictive`).
pub(crate) fn common_scale(p1: u8, s1: i8, p2: u8, s2: i8) -> i8 {
    let digits = (i32::from(p1) - i32::from(s1)).max(i32::from(p2) - i32::from(s2));
    i32::from(s1.max(s2)).min((38 - digits).max(0)) as i8
}

/// `DecimalDataUtils.doubleValue`: a decimal of precision up to 18 (Flink's compact form) is its
/// unscaled `long` as a `double` divided by the `double` 10^scale; a wider one is `BigDecimal.
/// doubleValue`, the correctly rounded double.
pub(crate) fn to_f64(unscaled: i128, precision: u8, scale: i8) -> f64 {
    if precision <= 18 {
        (unscaled as i64 as f64) / (10i64.pow(scale as u32) as f64)
    } else {
        format!("{unscaled}e-{scale}")
            .parse()
            .expect("a decimal is a valid double")
    }
}

/// Java's `Double.compare`: -0.0 is less than 0.0 and NaN is greater than everything, itself
/// included (`DecimalDataUtils.compare(DecimalData, double)` is this on the decimal's
/// `doubleValue`).
pub(crate) fn java_double_compare(a: f64, b: f64) -> Ordering {
    match a.partial_cmp(&b) {
        Some(Ordering::Equal) | None => {
            // Equal numbers (and -0.0 against 0.0) and NaNs: the bit patterns decide, with every
            // NaN above all numbers.
            let key = |x: f64| {
                if x.is_nan() {
                    i64::MAX
                } else {
                    let bits = x.to_bits() as i64;
                    bits ^ ((bits >> 63) & i64::MAX)
                }
            };
            key(a).cmp(&key(b))
        }
        Some(order) => order,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rescaling_rounds_half_up_away_from_zero_and_reports_overflow() {
        assert_eq!(rescale(150, 2, 1), Some(15));
        assert_eq!(rescale(155, 2, 1), Some(16));
        assert_eq!(rescale(-155, 2, 1), Some(-16));
        assert_eq!(rescale(154, 2, 1), Some(15));
        assert_eq!(rescale(5, 1, 0), Some(1));
        assert_eq!(rescale(-5, 1, 0), Some(-1));
        assert_eq!(rescale(4, 1, 0), Some(0));
        assert_eq!(rescale(5, 0, 2), Some(500));
        assert_eq!(rescale(7, 3, 3), Some(7));
        assert_eq!(rescale(i128::MAX, 0, 1), None);
        // 38 digits at scale 0 times 10^38 does not fit 128 bits.
        assert_eq!(rescale(10i128.pow(37), 0, 38), None);
    }

    #[test]
    fn decimals_compare_exactly_whatever_their_scales() {
        use Ordering::*;
        assert_eq!(compare(150, 2, 15, 1), Equal);
        assert_eq!(compare(1, 2, 0, 0), Greater);
        assert_eq!(compare(0, 0, 1, 10), Less);
        assert_eq!(compare(-1, 2, 0, 0), Less);
        assert_eq!(compare(-1, 0, -2, 0), Greater);
        // 10^38 - 1 at scale 0 against 10^38 - 1 at scale 10: the scale-10 one is 10^28 smaller.
        let nines = 10i128.pow(38) - 1;
        assert_eq!(compare(nines, 0, nines, 10), Greater);
        assert_eq!(compare(nines, 10, nines, 0), Less);
        assert_eq!(compare(wide(), 0, wide() - 1, 38), Greater);
    }

    fn wide() -> i128 {
        10i128.pow(37)
    }

    #[test]
    fn the_common_scale_gives_way_over_38_digits() {
        // DECIMAL(5, 2) and DECIMAL(38, 0): 38 integer digits leave no room for a scale.
        assert_eq!(common_scale(5, 2, 38, 0), 0);
        assert_eq!(common_scale(20, 10, 38, 0), 0);
        assert_eq!(common_scale(38, 10, 38, 10), 10);
        assert_eq!(common_scale(5, 2, 10, 0), 2);
        assert_eq!(common_scale(38, 20, 19, 0), 19);
    }

    #[test]
    fn java_orders_doubles_totally() {
        use Ordering::*;
        assert_eq!(java_double_compare(-0.0, 0.0), Less);
        assert_eq!(java_double_compare(0.0, -0.0), Greater);
        assert_eq!(java_double_compare(0.0, 0.0), Equal);
        assert_eq!(java_double_compare(f64::NAN, f64::NAN), Equal);
        assert_eq!(java_double_compare(f64::NAN, f64::INFINITY), Greater);
        assert_eq!(java_double_compare(f64::NEG_INFINITY, f64::NAN), Less);
        assert_eq!(java_double_compare(1.0, 2.0), Less);
        assert_eq!(java_double_compare(-1.5, -1.5), Equal);
    }

    #[test]
    fn a_decimal_is_a_double_as_flink_computes_it() {
        assert_eq!(to_f64(15, 5, 1), 1.5);
        assert_eq!(to_f64(-1, 38, 10), -1e-10);
        // Over 18 digits the correctly rounded double; up to 18, the unscaled long over 10^scale.
        assert_eq!(
            to_f64(9_007_199_254_740_993, 38, 0),
            9_007_199_254_740_992.0
        );
        assert_eq!(to_f64(0, 5, 2), 0.0);
    }
}
