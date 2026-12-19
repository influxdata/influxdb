use arrow::datatypes::{FieldRef, TimeUnit::Nanosecond};
use assert_matches::assert_matches;
use std::any::Any;
use std::sync::Arc;

use crate::error;
use arrow::{
    array::{Array, ArrayRef, cast},
    datatypes::{DataType, Field},
};
use datafusion::{
    common::Result,
    logical_expr::{Accumulator, Signature, Volatility},
    physical_expr::expressions::format_state_name,
    scalar::ScalarValue,
};
use datafusion::{
    common::plan_err,
    logical_expr::{
        AggregateUDFImpl,
        function::{AccumulatorArgs, StateFieldsArgs},
    },
};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct ModeUDF {
    signature: Signature,
}

impl ModeUDF {
    pub(super) fn new() -> Self {
        Self {
            // We need to allow `any` for the first param and a Timestamp for the second.
            // Rather than enumerating every `DataType` here (which could change over time),
            // just allow `any` for both params and check in `update_batch`.
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for ModeUDF {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        "mode"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        if arg_types.len() != 2 {
            return plan_err!("mode() requires two arguments");
        }
        match arg_types[1] {
            DataType::Timestamp(Nanosecond, _) => {}
            _ => return plan_err!("mode() requires the second argument to be a timestamp"),
        }
        Ok(arg_types[0].clone())
    }

    fn accumulator(&self, arg: AccumulatorArgs<'_>) -> Result<Box<dyn Accumulator>> {
        let time_data_type = arg.exprs[1].data_type(arg.schema)?;
        Ok(Box::new(ModeAccumulator::new(
            arg.return_field.data_type().clone(),
            time_data_type,
        )))
    }

    fn state_fields(&self, args: StateFieldsArgs<'_>) -> Result<Vec<FieldRef>> {
        let item_list = DataType::List(Arc::new(Field::new(
            "item",
            args.return_field.data_type().clone(),
            true,
        )));
        let timestamp_list = DataType::List(Arc::new(Field::new(
            "item",
            args.input_fields[1].data_type().clone(),
            true,
        )));

        Ok(vec![
            Arc::new(Field::new(
                format_state_name(args.name, "value"),
                item_list,
                true,
            )),
            Arc::new(Field::new(
                format_state_name(args.name, "timestamp"),
                timestamp_list,
                true,
            )),
        ])
    }
}

#[derive(Debug)]
struct ModeAccumulator {
    data_type: DataType,
    time_data_type: DataType,
    point_values: Vec<ScalarValue>,
    point_times: Vec<ScalarValue>,
}

impl ModeAccumulator {
    fn new(data_type: DataType, time_data_type: DataType) -> Self {
        Self {
            data_type,
            time_data_type,
            point_values: Vec::new(),
            point_times: Vec::new(),
        }
    }

    fn update(&mut self, point_values: ArrayRef, point_times: ArrayRef) -> Result<()> {
        assert_eq!(point_values.data_type(), &self.data_type);
        assert_matches!(point_times.data_type(), &DataType::Timestamp(Nanosecond, _));

        let nulls = point_values.nulls();
        let null_len = nulls.map_or(0, |nb| nb.null_count());

        self.point_values.reserve(point_values.len() - null_len);
        self.point_times.reserve(point_values.len() - null_len);

        for idx in 0..point_values.len() {
            if nulls.is_none_or(|nb| nb.is_valid(idx)) {
                let value = ScalarValue::try_from_array(&point_values, idx)?;
                let time = ScalarValue::try_from_array(&point_times, idx)?;
                self.point_values.push(value);
                self.point_times.push(time);
            }
        }
        Ok(())
    }

    fn mode(&self) -> Result<ScalarValue> {
        // This follows the documented InfluxQL semantics: the most frequent
        // value wins and ties are broken by the earliest occurrence of the
        // value. It is based on the original implementation in InfluxDB 1.x
        // https://github.com/influxdata/influxdb/blob/903b8cd0ea70daf3733a90978c579dc42b6f088c/query/call_iterator.go#L667
        // but does not reproduce the tie-breaking bug reported in
        // https://github.com/influxdata/influxdb/issues/26127, where the
        // smallest value was returned when every value occurred exactly once.

        if self.point_values.len() == 1 {
            return Ok(self.point_values[0].clone());
        }

        let point_times: Result<Vec<i64>, _> =
            self.point_times.iter().map(from_timestamp).collect();
        let point_times = point_times?;

        let mut points: Vec<(&ScalarValue, i64)> =
            self.point_values.iter().zip(point_times).collect();

        if points.is_empty() {
            return ScalarValue::try_from(&self.data_type);
        }

        // Sort by value so that equal values are adjacent. Values that do not
        // compare, i.e., NaN floats, are treated as equal for sorting; the
        // grouping below uses equality, so they still form their own groups.
        points.sort_by(|a, b| a.0.partial_cmp(b.0).unwrap_or(std::cmp::Ordering::Equal));

        let mut most_mode = points[0].0;
        let mut most_freq = 0;
        let mut most_time = i64::MAX;

        let mut idx = 0;
        while idx < points.len() {
            let value = points[idx].0;
            let mut curr_freq = 0;
            let mut curr_time = i64::MAX;
            while idx < points.len() && points[idx].0 == value {
                curr_freq += 1;
                curr_time = curr_time.min(points[idx].1);
                idx += 1;
            }
            if curr_freq > most_freq || (curr_freq == most_freq && curr_time < most_time) {
                most_freq = curr_freq;
                most_mode = value;
                most_time = curr_time;
            }
        }

        Ok(most_mode.clone())
    }

    // calculating the size for fixed length values, taking first batch size * number of batches
    // This method is faster than .full_size(), however it is not suitable for variable length values like strings or complex types
    fn fixed_size(&self) -> usize {
        std::mem::size_of_val(self)
            + (self
                .point_values
                .first()
                .map(ScalarValue::size)
                .unwrap_or(0)
                * self.point_values.capacity())
            + (std::mem::size_of::<i64>() * self.point_times.capacity())
    }

    // calculates the size as accurate as possible, call to this method is expensive
    fn full_size(&self) -> usize {
        std::mem::size_of_val(self)
            + self
                .point_values
                .iter()
                .map(ScalarValue::size)
                .sum::<usize>()
            + (std::mem::size_of::<i64>() * self.point_times.capacity())
    }
}

impl Accumulator for ModeAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        assert_eq!(values.len(), 2);
        assert_eq!(values[0].len(), values[1].len());

        self.update(Arc::clone(&values[0]), Arc::clone(&values[1]))
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        self.mode()
    }

    fn size(&self) -> usize {
        match &self.data_type {
            DataType::Boolean | DataType::Null => self.fixed_size(),
            d if d.is_primitive() => self.fixed_size(),
            _ => self.full_size(),
        }
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let v_arr = ScalarValue::new_list_nullable(&self.point_values, &self.data_type);
        let t_arr = ScalarValue::new_list_nullable(&self.point_times, &self.time_data_type);

        Ok(vec![ScalarValue::List(v_arr), ScalarValue::List(t_arr)])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        assert_eq!(states.len(), 2);
        assert_eq!(states[0].len(), states[1].len());

        let point_values_array = cast::as_list_array(&states[0]);
        let point_times_array = cast::as_list_array(&states[1]);
        for idx in 0..point_values_array.len() {
            self.update(point_values_array.value(idx), point_times_array.value(idx))?;
        }
        Ok(())
    }
}

/// Take a scalar timestamptz, and return a UTC nanoseconds.
///
/// Nanoseconds provided should always be in UTC, even if TZ differs. The offset
/// information is not retained.
fn from_timestamp(time: &ScalarValue) -> Result<i64> {
    match time {
        ScalarValue::TimestampNanosecond(nano, _tz) => Ok(nano.unwrap_or(0)),
        sv => error::internal(format!(
            "expected TimestampNanosecond for mode timestamp, got {}",
            sv.data_type()
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Float64Array, Int64Array, StringArray, TimestampNanosecondArray};
    use arrow::datatypes::TimeUnit;

    fn mode_of(values: ArrayRef, times: Vec<i64>) -> ScalarValue {
        let mut acc = ModeAccumulator::new(
            values.data_type().clone(),
            DataType::Timestamp(TimeUnit::Nanosecond, None),
        );
        let times: ArrayRef = Arc::new(TimestampNanosecondArray::from(times));
        acc.update_batch(&[values, times]).unwrap();
        acc.evaluate().unwrap()
    }

    #[test]
    fn ties_are_broken_by_earliest_occurrence() {
        // Every value occurs once: the smallest value used to win, but the
        // value that occurred first should.
        assert_eq!(
            mode_of(
                Arc::new(Float64Array::from(vec![2.0, 1.0, 4.0, 0.0])),
                vec![0, 1, 2, 3],
            ),
            ScalarValue::Float64(Some(2.0))
        );

        // Repeated values: the value whose first occurrence is earliest wins.
        assert_eq!(
            mode_of(
                Arc::new(Float64Array::from(vec![0.0, 0.0, 2.0, 2.0])),
                vec![4, 5, 0, 1],
            ),
            ScalarValue::Float64(Some(2.0))
        );
    }

    #[test]
    fn most_frequent_value_wins() {
        assert_eq!(
            mode_of(
                Arc::new(Int64Array::from(vec![1, 1, 2, 2, 2, 3])),
                vec![5, 6, 0, 1, 2, 3],
            ),
            ScalarValue::Int64(Some(2))
        );
    }

    #[test]
    fn earliest_time_within_a_value_is_used() {
        // Both values occur twice. The occurrences of 2 are out of time order,
        // but its earliest one (1) is before the earliest occurrence of 1 (5).
        assert_eq!(
            mode_of(
                Arc::new(Float64Array::from(vec![2.0, 2.0, 1.0, 1.0])),
                vec![9, 1, 5, 6],
            ),
            ScalarValue::Float64(Some(2.0))
        );
    }

    #[test]
    fn null_values_are_ignored() {
        assert_eq!(
            mode_of(
                Arc::new(Float64Array::from(vec![
                    Some(1.0),
                    None,
                    Some(1.0),
                    Some(2.0),
                ])),
                vec![0, 1, 2, 3],
            ),
            ScalarValue::Float64(Some(1.0))
        );
    }

    #[test]
    fn string_values_are_supported() {
        assert_eq!(
            mode_of(
                Arc::new(StringArray::from(vec!["b", "a", "b", "c"])),
                vec![0, 1, 2, 3],
            ),
            ScalarValue::Utf8(Some("b".to_string()))
        );
    }

    #[test]
    fn empty_input_yields_null() {
        let mut acc = ModeAccumulator::new(
            DataType::Float64,
            DataType::Timestamp(TimeUnit::Nanosecond, None),
        );
        assert_eq!(acc.evaluate().unwrap(), ScalarValue::Float64(None));
    }
}
