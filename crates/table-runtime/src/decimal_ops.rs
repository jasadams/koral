//! Exact `DECIMAL` arithmetic with 256-bit intermediates: Flink's `DecimalDataUtils.add`, `subtract`,
//! `multiply`, `divide` and `mod` over the unscaled `i128` of an Arrow `Decimal128`.
//!
//! How the Java maps: `BigDecimal` is not ported. Each operation is exact (a 38 digit operand
//! times another has 76 digits, so the intermediate is 256 bits), then `fromBigDecimal` rounds half
//! up to the result type's scale and gives NULL when the value needs more digits than the
//! precision. A division is `BigDecimal.divide(divisor, MathContext(38, HALF_UP))` first, which
//! rounds the quotient to 38 significant digits, and then the same rounding to the scale; a
//! remainder is `BigDecimal.remainder`, which fails with `Division impossible` when the integer
//! quotient needs more than 38 digits.

/// An unsigned 256-bit integer, `high` and `low` halves.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct U256 {
    hi: u128,
    lo: u128,
}

impl U256 {
    pub(crate) const ZERO: Self = Self { hi: 0, lo: 0 };

    pub(crate) fn from_u128(value: u128) -> Self {
        Self { hi: 0, lo: value }
    }

    /// `a * b`.
    pub(crate) fn mul(a: u128, b: u128) -> Self {
        let mask = u128::from(u64::MAX);
        let (a0, a1) = (a & mask, a >> 64);
        let (b0, b1) = (b & mask, b >> 64);
        let p00 = a0 * b0;
        let p01 = a0 * b1;
        let p10 = a1 * b0;
        let p11 = a1 * b1;
        let middle = (p00 >> 64) + (p01 & mask) + (p10 & mask);
        Self {
            hi: p11 + (p01 >> 64) + (p10 >> 64) + (middle >> 64),
            lo: (p00 & mask) | (middle << 64),
        }
    }

    pub(crate) fn is_zero(self) -> bool {
        self == Self::ZERO
    }

    pub(crate) fn to_u128(self) -> Option<u128> {
        (self.hi == 0).then_some(self.lo)
    }

    pub(crate) fn checked_add(self, other: Self) -> Option<Self> {
        let (lo, carry) = self.lo.overflowing_add(other.lo);
        let hi = self
            .hi
            .checked_add(other.hi)?
            .checked_add(u128::from(carry))?;
        Some(Self { hi, lo })
    }

    /// `self - other`, which must not be negative.
    pub(crate) fn checked_sub(self, other: Self) -> Option<Self> {
        if self < other {
            return None;
        }
        let (lo, borrow) = self.lo.overflowing_sub(other.lo);
        Some(Self {
            hi: self.hi - other.hi - u128::from(borrow),
            lo,
        })
    }

    /// `self * m`, `None` past 256 bits.
    pub(crate) fn checked_mul_u128(self, m: u128) -> Option<Self> {
        let low = Self::mul(self.lo, m);
        let high = self.hi.checked_mul(m)?;
        Some(Self {
            hi: low.hi.checked_add(high)?,
            lo: low.lo,
        })
    }

    fn bit(self, index: u32) -> bool {
        if index >= 128 {
            (self.hi >> (index - 128)) & 1 == 1
        } else {
            (self.lo >> index) & 1 == 1
        }
    }

    fn shl1_with(self, bit: bool) -> Self {
        Self {
            hi: (self.hi << 1) | (self.lo >> 127),
            lo: (self.lo << 1) | u128::from(bit),
        }
    }

    fn set_bit(&mut self, index: u32) {
        if index >= 128 {
            self.hi |= 1 << (index - 128);
        } else {
            self.lo |= 1 << index;
        }
    }

    /// `(self / divisor, self % divisor)`; the divisor is at most 2^254 so the shifted remainder
    /// never overflows.
    pub(crate) fn div_rem(self, divisor: Self) -> (Self, Self) {
        assert!(!divisor.is_zero());
        let (mut quotient, mut remainder) = (Self::ZERO, Self::ZERO);
        for index in (0..256).rev() {
            remainder = remainder.shl1_with(self.bit(index));
            if remainder >= divisor {
                remainder = remainder.checked_sub(divisor).expect("not below");
                quotient.set_bit(index);
            }
        }
        (quotient, remainder)
    }

    /// `10^n` for `n` up to 77.
    pub(crate) fn pow10(n: u32) -> Self {
        let mut value = Self::from_u128(1);
        let mut left = n;
        while left > 0 {
            let step = left.min(38);
            value = value
                .checked_mul_u128(10u128.pow(step))
                .expect("10^77 fits 256 bits");
            left -= step;
        }
        value
    }
}

/// `DecimalData.fromBigDecimal(value, precision, scale)` for `value = ±magnitude / 10^from_scale`:
/// the value rounded half up (away from zero on a tie) to `scale` digits, `None` (NULL) when it
/// needs more than `precision` digits.
pub(crate) fn round_to(
    negative: bool,
    magnitude: U256,
    from_scale: i32,
    precision: u8,
    scale: i8,
) -> Option<i128> {
    let shift = i32::from(scale) - from_scale;
    let rounded = if shift >= 0 {
        magnitude
            .checked_mul_u128(10u128.pow(u32::try_from(shift).ok()?.min(38)))?
            .checked_mul_u128(if shift > 38 {
                10u128.pow(u32::try_from(shift).ok()? - 38)
            } else {
                1
            })?
    } else {
        let divisor = U256::pow10(u32::try_from(-shift).ok()?);
        let (quotient, remainder) = magnitude.div_rem(divisor);
        // Half up: a remainder of at least half the divisor rounds away from zero.
        let twice = remainder.checked_mul_u128(2)?;
        if twice >= divisor {
            quotient.checked_add(U256::from_u128(1))?
        } else {
            quotient
        }
    };
    let value = rounded.to_u128()?;
    if value >= 10u128.pow(u32::from(precision)) {
        return None;
    }
    let value = i128::try_from(value).ok()?;
    Some(if negative { -value } else { value })
}

fn magnitude(value: i128) -> u128 {
    value.unsigned_abs()
}

/// A signed 256-bit value as a sign and a magnitude.
#[derive(Clone, Copy)]
struct Signed {
    negative: bool,
    magnitude: U256,
}

impl Signed {
    fn of(value: i128, scale_up: u32) -> Option<Self> {
        Some(Self {
            negative: value < 0,
            magnitude: U256::from_u128(magnitude(value)).checked_mul_u128_pow10(scale_up)?,
        })
    }

    fn add(self, other: Self) -> Option<Self> {
        if self.negative == other.negative {
            Some(Self {
                negative: self.negative,
                magnitude: self.magnitude.checked_add(other.magnitude)?,
            })
        } else if self.magnitude >= other.magnitude {
            Some(Self {
                negative: self.negative,
                magnitude: self.magnitude.checked_sub(other.magnitude)?,
            })
        } else {
            Some(Self {
                negative: other.negative,
                magnitude: other.magnitude.checked_sub(self.magnitude)?,
            })
        }
    }
}

impl U256 {
    /// `self * 10^n`, `None` past 256 bits.
    pub(crate) fn checked_mul_u128_pow10(self, n: u32) -> Option<Self> {
        let mut value = self;
        let mut left = n;
        while left > 0 {
            let step = left.min(38);
            value = value.checked_mul_u128(10u128.pow(step))?;
            left -= step;
        }
        Some(value)
    }
}

/// `DecimalDataUtils.add` and `subtract`: `a / 10^sa` plus or minus `b / 10^sb`, as a
/// `DECIMAL(precision, scale)`.
pub(crate) fn add_sub(
    a: i128,
    sa: i8,
    b: i128,
    sb: i8,
    subtract: bool,
    precision: u8,
    scale: i8,
) -> Option<i128> {
    let common = sa.max(sb);
    let left = Signed::of(a, u32::from((common - sa) as u8))?;
    let mut right = Signed::of(b, u32::from((common - sb) as u8))?;
    if subtract {
        right.negative = !right.negative;
    }
    let sum = left.add(right)?;
    round_to(
        sum.negative && !sum.magnitude.is_zero(),
        sum.magnitude,
        i32::from(common),
        precision,
        scale,
    )
}

/// `DecimalDataUtils.multiply`.
pub(crate) fn multiply(a: i128, sa: i8, b: i128, sb: i8, precision: u8, scale: i8) -> Option<i128> {
    let product = U256::mul(magnitude(a), magnitude(b));
    round_to(
        (a < 0) != (b < 0),
        product,
        i32::from(sa) + i32::from(sb),
        precision,
        scale,
    )
}

/// What a decimal division or remainder can fail with besides an overflow to NULL.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum DecimalError {
    DivisionByZero,
    DivisionImpossible,
}

/// `DecimalDataUtils.divide`: `BigDecimal.divide(divisor, MathContext(38, HALF_UP))`, then
/// `fromBigDecimal(_, precision, scale)`.
pub(crate) fn divide(
    a: i128,
    sa: i8,
    b: i128,
    sb: i8,
    precision: u8,
    scale: i8,
) -> Result<Option<i128>, DecimalError> {
    if b == 0 {
        return Err(DecimalError::DivisionByZero);
    }
    if a == 0 {
        return Ok(Some(0));
    }
    let (dividend, divisor) = (magnitude(a), magnitude(b));
    let (digits_a, digits_b) = (digits(dividend), digits(divisor));
    // Scale the dividend so the quotient has at least 39 digits: more than the 38 that are kept.
    let k = (39 + i64::from(digits_b) - i64::from(digits_a)).max(0) as u32;
    let scaled = U256::from_u128(dividend)
        .checked_mul_u128_pow10(k)
        .expect("39 + digits(divisor) digits fit 256 bits");
    let (quotient, _) = scaled.div_rem(U256::from_u128(divisor));
    let n = digits_u256(quotient);
    // Round to 38 significant digits, half up. The quotient's own remainder only matters for a
    // tie, which is decided by the dropped digits alone (a remainder can only add to them).
    let drop = n.saturating_sub(38);
    let (kept, exponent) = if drop == 0 {
        (quotient, 0i32)
    } else {
        let unit = U256::pow10(drop);
        let (kept, dropped) = quotient.div_rem(unit);
        let half = U256::pow10(drop - 1).checked_mul_u128(5).expect("fits");
        let kept = if dropped >= half {
            kept.checked_add(U256::from_u128(1)).expect("fits")
        } else {
            kept
        };
        (kept, drop as i32)
    };
    // value = kept * 10^(exponent - k) * 10^(sb - sa)
    let from_scale = (k as i32) - exponent + i32::from(sa) - i32::from(sb);
    Ok(round_to(
        (a < 0) != (b < 0),
        kept,
        from_scale,
        precision,
        scale,
    ))
}

fn digits(value: u128) -> u32 {
    value.checked_ilog10().map_or(1, |l| l + 1)
}

fn digits_u256(value: U256) -> u32 {
    let mut n = 1;
    while n < 78 && value >= U256::pow10(n) {
        n += 1;
    }
    n
}

/// `DecimalDataUtils.mod`: `BigDecimal.remainder(divisor, MathContext(38, HALF_UP))`, then
/// `fromBigDecimal`: the remainder of the truncated integer quotient, sign of the dividend.
pub(crate) fn remainder(
    a: i128,
    sa: i8,
    b: i128,
    sb: i8,
    precision: u8,
    scale: i8,
) -> Result<Option<i128>, DecimalError> {
    if b == 0 {
        return Err(DecimalError::DivisionByZero);
    }
    let common = sa.max(sb);
    let left = U256::from_u128(magnitude(a))
        .checked_mul_u128_pow10(u32::from((common - sa) as u8))
        .expect("fits");
    let right = U256::from_u128(magnitude(b))
        .checked_mul_u128_pow10(u32::from((common - sb) as u8))
        .expect("fits");
    let (quotient, rest) = left.div_rem(right);
    // `BigDecimal.remainder(divisor, mc)` takes the integer quotient to 38 digits (cut, not
    // rounded) and fails with "Division impossible" when that cut quotient times the divisor
    // leaves a remainder of at least the divisor: that is, when the cut dropped a nonzero digit.
    let digits = digits_u256(quotient);
    if digits > 38 {
        let (_, dropped) = quotient.div_rem(U256::pow10(digits - 38));
        if !dropped.is_zero() {
            return Err(DecimalError::DivisionImpossible);
        }
    }
    Ok(round_to(
        a < 0 && !rest.is_zero(),
        rest,
        i32::from(common),
        precision,
        scale,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wide_multiplication_and_division_agree_with_small_numbers() {
        for (a, b) in [
            (0u128, 5u128),
            (7, 9),
            (u64::MAX as u128, u64::MAX as u128),
            (10u128.pow(38) - 1, 10u128.pow(38) - 1),
        ] {
            let p = U256::mul(a, b);
            if let (Some(x), Some(y)) = (a.checked_mul(b), p.to_u128()) {
                assert_eq!(x, y);
            }
            if b != 0 {
                let (q, r) = p.div_rem(U256::from_u128(b));
                assert_eq!((q.to_u128(), r.to_u128()), (Some(a), Some(0)));
            }
        }
        let (q, r) = U256::mul(10u128.pow(38) - 1, 10u128.pow(38) - 1)
            .div_rem(U256::from_u128(10u128.pow(38)));
        // (10^38-1)^2 = 10^76 - 2*10^38 + 1
        assert_eq!(r.to_u128(), Some(1));
        assert_eq!(q, U256::pow10(38).checked_sub(U256::from_u128(2)).unwrap());
    }

    #[test]
    fn addition_multiplication_division_and_remainder() {
        // 1.50 + 2.250 = 3.750 as DECIMAL(12, 3)
        assert_eq!(add_sub(150, 2, 2250, 3, false, 12, 3), Some(3750));
        assert_eq!(add_sub(150, 2, 2250, 3, true, 12, 3), Some(-750));
        // 99999999999999999999999999999999999999 + the same overflows DECIMAL(38, 0) to NULL.
        let nines = 10i128.pow(38) - 1;
        assert_eq!(add_sub(nines, 0, nines, 0, false, 38, 0), None);
        assert_eq!(add_sub(nines, 0, -nines, 0, false, 38, 0), Some(0));
        // 1.5 * 2.25 = 3.375 -> DECIMAL(16, 5)
        assert_eq!(multiply(150, 2, 2250, 3, 16, 5), Some(337_500));
        assert_eq!(
            multiply(10i128.pow(20), 10, 10i128.pow(20), 10, 38, 6),
            Some(10i128.pow(26))
        );
        // 1.5 / 2.25 = 0.66666667 -> DECIMAL(19, 8)
        assert_eq!(divide(150, 2, 2250, 3, 19, 8), Ok(Some(66_666_667)));
        assert_eq!(divide(1, 0, 3, 0, 38, 6), Ok(Some(333_333)));
        assert_eq!(divide(-1, 0, 3, 0, 38, 6), Ok(Some(-333_333)));
        assert_eq!(divide(2, 0, 3, 0, 38, 6), Ok(Some(666_667)));
        assert_eq!(divide(5, 0, 0, 0, 38, 6), Err(DecimalError::DivisionByZero));
        // 7 % 3 and -7 % 3 (sign of the dividend), 5.0 % 3
        assert_eq!(remainder(7, 0, 3, 0, 5, 0), Ok(Some(1)));
        assert_eq!(remainder(-7, 0, 3, 0, 5, 0), Ok(Some(-1)));
        assert_eq!(remainder(50, 1, 3, 0, 5, 1), Ok(Some(20)));
        assert_eq!(
            remainder(5, 0, 0, 0, 5, 0),
            Err(DecimalError::DivisionByZero)
        );
    }

    #[derive(Debug, PartialEq)]
    enum Expect {
        Value(i128),
        Null,
        DivZero,
        Impossible,
    }

    #[allow(clippy::type_complexity)]
    const VECTORS: &[(&str, i128, i8, i128, i8, u8, i8, Expect)] =
        include!("../tests/fixtures/decimal_vectors.rs");

    /// Vectors made with Python's `decimal` (precision 38 or 300, `ROUND_HALF_UP`), which follow
    /// the `BigDecimal` operations `DecimalDataUtils` calls.
    #[test]
    fn random_vectors_agree_with_python_decimal() {
        let mut checked = 0;
        for (op, a, sa, b, sb, p, s, expected) in VECTORS {
            let actual = match *op {
                "add" => match add_sub(*a, *sa, *b, *sb, false, *p, *s) {
                    Some(v) => Expect::Value(v),
                    None => Expect::Null,
                },
                "sub" => match add_sub(*a, *sa, *b, *sb, true, *p, *s) {
                    Some(v) => Expect::Value(v),
                    None => Expect::Null,
                },
                "mul" => match multiply(*a, *sa, *b, *sb, *p, *s) {
                    Some(v) => Expect::Value(v),
                    None => Expect::Null,
                },
                "div" => match divide(*a, *sa, *b, *sb, *p, *s) {
                    Ok(Some(v)) => Expect::Value(v),
                    Ok(None) => Expect::Null,
                    Err(DecimalError::DivisionByZero) => Expect::DivZero,
                    Err(DecimalError::DivisionImpossible) => Expect::Impossible,
                },
                _ => match remainder(*a, *sa, *b, *sb, *p, *s) {
                    Ok(Some(v)) => Expect::Value(v),
                    Ok(None) => Expect::Null,
                    Err(DecimalError::DivisionByZero) => Expect::DivZero,
                    Err(DecimalError::DivisionImpossible) => Expect::Impossible,
                },
            };
            assert_eq!(
                &actual, expected,
                "{op} {a}e-{sa} {b}e-{sb} -> DECIMAL({p},{s})"
            );
            checked += 1;
        }
        assert!(checked > 1_000);
    }
}
