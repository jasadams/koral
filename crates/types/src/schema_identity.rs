//! Stable supported-Arrow schema identity codec v2, not a general serializer.
//! Exhaustive matching makes any newly admitted Arrow type a reviewed codec change.
use super::*;
use arrow_schema::{IntervalUnit, TimeUnit};

fn unit(value: &TimeUnit) -> u8 {
    match value {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 2,
        TimeUnit::Nanosecond => 3,
    }
}
pub(super) fn field(value: &arrow_schema::Field, out: &mut Vec<u8>) -> Result<(), Invalid> {
    text(value.name(), out);
    out.push(u8::from(value.is_nullable()));
    data_type(value.data_type(), out)?;
    canonical_metadata(value.metadata(), out);
    Ok(())
}
fn data_type(value: &DataType, out: &mut Vec<u8>) -> Result<(), Invalid> {
    let tag = match value {
        DataType::Null => 0,
        DataType::Boolean => 1,
        DataType::Int8 => 2,
        DataType::Int16 => 3,
        DataType::Int32 => 4,
        DataType::Int64 => 5,
        DataType::UInt8 => 6,
        DataType::UInt16 => 7,
        DataType::UInt32 => 8,
        DataType::UInt64 => 9,
        DataType::Float16 => 10,
        DataType::Float32 => 11,
        DataType::Float64 => 12,
        DataType::Timestamp(..) => 13,
        DataType::Date32 => 14,
        DataType::Date64 => 15,
        DataType::Time32(_) => 16,
        DataType::Time64(_) => 17,
        DataType::Duration(_) => 18,
        DataType::Interval(_) => 19,
        DataType::Binary => 20,
        DataType::FixedSizeBinary(_) => 21,
        DataType::LargeBinary => 22,
        DataType::BinaryView => 23,
        DataType::Utf8 => 24,
        DataType::LargeUtf8 => 25,
        DataType::Utf8View => 26,
        DataType::List(_) => 27,
        DataType::LargeList(_) => 28,
        DataType::FixedSizeList(..) => 29,
        DataType::Struct(_) => 30,
        DataType::Decimal128(..) => 31,
        DataType::Decimal256(..) => 32,
        DataType::Map(..) => 33,
        DataType::Union(..)
        | DataType::Dictionary(..)
        | DataType::RunEndEncoded(..)
        | DataType::ListView(_)
        | DataType::LargeListView(_) => return Err(Invalid::Unsupported),
    };
    out.push(tag);
    match value {
        DataType::Timestamp(time_unit, zone) => {
            out.push(unit(time_unit));
            match zone {
                None => out.push(0),
                Some(zone) => {
                    out.push(1);
                    text(zone, out);
                }
            }
        }
        DataType::Time32(value) | DataType::Time64(value) | DataType::Duration(value) => {
            out.push(unit(value))
        }
        DataType::Interval(value) => out.push(match value {
            IntervalUnit::YearMonth => 0,
            IntervalUnit::DayTime => 1,
            IntervalUnit::MonthDayNano => 2,
        }),
        DataType::FixedSizeBinary(size) => out.extend_from_slice(&size.to_le_bytes()),
        DataType::List(value) | DataType::LargeList(value) => field(value, out)?,
        DataType::FixedSizeList(value, size) => {
            out.extend_from_slice(&size.to_le_bytes());
            field(value, out)?;
        }
        DataType::Struct(fields) => {
            out.extend_from_slice(&(fields.len() as u64).to_le_bytes());
            for value in fields {
                field(value, out)?;
            }
        }
        DataType::Decimal128(precision, scale) | DataType::Decimal256(precision, scale) => {
            out.push(*precision);
            out.extend_from_slice(&scale.to_le_bytes());
        }
        DataType::Map(value, sorted) => {
            out.push(u8::from(*sorted));
            field(value, out)?;
        }
        _ => {} // parameterless types, already exhaustively classified above
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn supported_arrow_identity_byte_vectors() {
        let parameterless = [
            DataType::Null,
            DataType::Boolean,
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::UInt8,
            DataType::UInt16,
            DataType::UInt32,
            DataType::UInt64,
            DataType::Float16,
            DataType::Float32,
            DataType::Float64,
        ];
        for (tag, value) in parameterless.iter().enumerate() {
            let mut bytes = Vec::new();
            data_type(value, &mut bytes).unwrap();
            assert_eq!(bytes, vec![tag as u8]);
        }
        let vectors = [
            (
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                vec![13, 3, 0],
            ),
            (
                DataType::Timestamp(TimeUnit::Nanosecond, Some("".into())),
                vec![13, 3, 1, 0, 0, 0, 0, 0, 0, 0, 0],
            ),
            (
                DataType::Timestamp(TimeUnit::Microsecond, Some("雪".into())),
                vec![13, 2, 1, 3, 0, 0, 0, 0, 0, 0, 0, 0xe9, 0x9b, 0xaa],
            ),
            (DataType::Date32, vec![14]),
            (DataType::Date64, vec![15]),
            (DataType::Time32(TimeUnit::Second), vec![16, 0]),
            (DataType::Time32(TimeUnit::Millisecond), vec![16, 1]),
            (DataType::Time64(TimeUnit::Microsecond), vec![17, 2]),
            (DataType::Time64(TimeUnit::Nanosecond), vec![17, 3]),
            (DataType::Duration(TimeUnit::Second), vec![18, 0]),
            (DataType::Interval(IntervalUnit::YearMonth), vec![19, 0]),
            (DataType::Interval(IntervalUnit::DayTime), vec![19, 1]),
            (DataType::Interval(IntervalUnit::MonthDayNano), vec![19, 2]),
            (DataType::Binary, vec![20]),
            (
                DataType::FixedSizeBinary(i32::MAX),
                vec![21, 255, 255, 255, 127],
            ),
            (DataType::LargeBinary, vec![22]),
            (DataType::BinaryView, vec![23]),
            (DataType::Utf8, vec![24]),
            (DataType::LargeUtf8, vec![25]),
            (DataType::Utf8View, vec![26]),
            (DataType::Decimal128(38, 38), vec![31, 38, 38]),
            (DataType::Decimal256(76, -128), vec![32, 76, 128]),
        ];
        for (value, expected) in vectors {
            let mut encoded = Vec::new();
            data_type(&value, &mut encoded).unwrap();
            assert_eq!(encoded, expected);
        }
        // Child field: name x (u64 byte count), non-null, Int64 tag5, empty metadata.
        let child = Arc::new(arrow_schema::Field::new("x", DataType::Int64, false));
        let child_bytes = vec![1, 0, 0, 0, 0, 0, 0, 0, b'x', 0, 5, 0, 0, 0, 0, 0, 0, 0, 0];
        for (value, prefix) in [
            (DataType::List(child.clone()), vec![27]),
            (DataType::LargeList(child.clone()), vec![28]),
            (
                DataType::FixedSizeList(child.clone(), i32::MAX),
                vec![29, 255, 255, 255, 127],
            ),
            (
                DataType::Struct(vec![child].into()),
                vec![30, 1, 0, 0, 0, 0, 0, 0, 0],
            ),
        ] {
            let mut expected = prefix;
            expected.extend_from_slice(&child_bytes);
            let mut encoded = Vec::new();
            data_type(&value, &mut encoded).unwrap();
            assert_eq!(encoded, expected);
        }
        let entries = Arc::new(arrow_schema::Field::new(
            "e",
            DataType::Struct(
                vec![
                    arrow_schema::Field::new("k", DataType::Int64, false),
                    arrow_schema::Field::new("v", DataType::Utf8, true),
                ]
                .into(),
            ),
            false,
        ));
        let expected = vec![
            33, 1, 1, 0, 0, 0, 0, 0, 0, 0, b'e', 0, 30, 2, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0,
            0, 0, b'k', 0, 5, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, b'v', 1, 24, 0, 0, 0,
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        ];
        let mut encoded = Vec::new();
        data_type(&DataType::Map(entries, true), &mut encoded).unwrap();
        assert_eq!(encoded, expected);
    }
}
