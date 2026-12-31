//! Maps Arrow columns to [`CellValue`]s.

use arrow::array::{Array, AsArray as _};
use arrow::datatypes::{
    DataType, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, TimeUnit,
    UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow::record_batch::RecordBatch;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use duckdb::core::LogicalTypeId;
use kestrel_core::CellValue;

const DATE_TIME: &str = "%Y-%m-%d %H:%M:%S%.f";

/// Appends the rows of `batch` to `rows`. `types` holds DuckDB's type of every column.
pub(crate) fn append_rows(
    batch: &RecordBatch,
    types: &[LogicalTypeId],
    rows: &mut Vec<Vec<CellValue>>,
) {
    let count = batch.num_rows();
    let start = rows.len();
    rows.extend((0..count).map(|_| Vec::with_capacity(batch.num_columns())));
    for (column, kind) in batch.columns().iter().zip(types) {
        let nulls = column.logical_nulls();
        let cell = cell_reader(column.as_ref(), kind);
        for (index, row) in rows[start..].iter_mut().enumerate() {
            row.push(
                if nulls.as_ref().is_some_and(|nulls| nulls.is_null(index)) {
                    CellValue::Null
                } else {
                    cell(index)
                },
            );
        }
    }
}

/// Resolves the type once per column rather than once per cell.
fn cell_reader<'a>(
    array: &'a dyn Array,
    kind: &LogicalTypeId,
) -> Box<dyn Fn(usize) -> CellValue + 'a> {
    match kind {
        // Arrow carries neither the offset nor a readable number, so say so instead of showing
        // a wrong value.
        LogicalTypeId::TimeTZ | LogicalTypeId::Bignum => {
            return Box::new(|_| CellValue::other("<cast to VARCHAR to show>"));
        }
        LogicalTypeId::Bit => {
            let values = array.as_binary::<i32>();
            return Box::new(move |index| CellValue::text(bit_string(values.value(index))));
        }
        _ => {}
    }
    macro_rules! int {
        ($kind:ty) => {{
            let values = array.as_primitive::<$kind>();
            Box::new(move |index| CellValue::Int(values.value(index).into()))
        }};
    }
    match array.data_type() {
        DataType::Boolean => {
            let values = array.as_boolean();
            Box::new(move |index| CellValue::Bool(values.value(index)))
        }
        DataType::Int8 => int!(Int8Type),
        DataType::Int16 => int!(Int16Type),
        DataType::Int32 => int!(Int32Type),
        DataType::Int64 => int!(Int64Type),
        DataType::UInt8 => int!(UInt8Type),
        DataType::UInt16 => int!(UInt16Type),
        DataType::UInt32 => int!(UInt32Type),
        DataType::UInt64 => {
            let values = array.as_primitive::<UInt64Type>();
            Box::new(move |index| {
                let value = values.value(index);
                i64::try_from(value)
                    .map_or_else(|_| CellValue::text(value.to_string()), CellValue::Int)
            })
        }
        DataType::Float32 => {
            let values = array.as_primitive::<Float32Type>();
            Box::new(move |index| CellValue::Float(values.value(index).into()))
        }
        DataType::Float64 => {
            let values = array.as_primitive::<Float64Type>();
            Box::new(move |index| CellValue::Float(values.value(index)))
        }
        DataType::Utf8 => {
            let values = array.as_string::<i32>();
            Box::new(move |index| CellValue::text(values.value(index)))
        }
        DataType::Binary => {
            let values = array.as_binary::<i32>();
            Box::new(move |index| CellValue::Bytes(values.value(index).into()))
        }
        // Decimals, temporal values and nested types are shown as text, which keeps them exact.
        kind => {
            let nested = kind.is_nested();
            let options = FormatOptions::new()
                .with_null("NULL")
                // One odd element should not hide the rest of a list.
                .with_display_error(nested)
                .with_datetime_format(Some(DATE_TIME))
                .with_timestamp_format(Some(DATE_TIME))
                .with_timestamp_tz_format(Some("%Y-%m-%d %H:%M:%S%.f%:z"));
            match ArrayFormatter::try_new(array, &options) {
                Ok(formatter) => {
                    Box::new(move |index| match formatter.value(index).try_to_string() {
                        Ok(text) if nested => CellValue::other(text),
                        Ok(text) => CellValue::text(text),
                        Err(err) => special_time(array, index).map_or_else(
                            || CellValue::other(format!("<decode error: {err}>")),
                            CellValue::text,
                        ),
                    })
                }
                Err(err) => {
                    let message = format!("<decode error: {err}>");
                    Box::new(move |_| CellValue::other(message.as_str()))
                }
            }
        }
    }
}

/// Values DuckDB has but calendar libraries do not: infinite dates, midnight at the end of a day and
/// years beyond 262143.
fn special_time(array: &dyn Array, index: usize) -> Option<String> {
    let data = array.to_data();
    let (raw, infinity, end_of_day) = match array.data_type() {
        DataType::Date32 => {
            let raw = *data.buffer::<i32>(0).get(index)?;
            (i64::from(raw), i64::from(i32::MAX), None)
        }
        DataType::Timestamp(..) | DataType::Time64(_) => {
            let raw = *data.buffer::<i64>(0).get(index)?;
            let end_of_day = match array.data_type() {
                DataType::Time64(TimeUnit::Microsecond) => Some(86_400_000_000),
                DataType::Time64(TimeUnit::Nanosecond) => Some(86_400_000_000_000),
                _ => None,
            };
            (raw, i64::MAX, end_of_day)
        }
        _ => return None,
    };
    Some(if raw == infinity {
        "infinity".to_string()
    } else if raw == -infinity {
        "-infinity".to_string()
    } else if Some(raw) == end_of_day {
        "24:00:00".to_string()
    } else {
        "<out of range, cast to VARCHAR to show>".to_string()
    })
}

/// Formats a `BIT` value: the first byte counts the unused bits at the start of the second.
fn bit_string(raw: &[u8]) -> String {
    let Some((&unused, bytes)) = raw.split_first() else {
        return String::new();
    };
    let bits: String = bytes.iter().map(|byte| format!("{byte:08b}")).collect();
    bits.get(usize::from(unused)..)
        .unwrap_or_default()
        .to_string()
}
