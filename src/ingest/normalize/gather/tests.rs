use arrow_array::types::ArrowDictionaryKeyType;
use arrow_array::{
    BinaryArray, BinaryViewArray, DictionaryArray, FixedSizeListArray, GenericListArray, GenericListViewArray,
    LargeBinaryArray, LargeStringArray, OffsetSizeTrait, PrimitiveArray, StringArray, StringViewArray, UInt64Array,
    downcast_integer,
};
use arrow_buffer::Buffer;
use arrow_schema::{FieldRef, IntervalUnit, TimeUnit};
use arrow_select::take::take;

use super::*;

/// The numbers of a linear congruential generator, so every run of a test checks the same arrays.
struct Random(u64);

impl Random {
    fn below(&mut self, limit: usize) -> usize {
        self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        usize::try_from(self.0 >> 33).unwrap() % limit
    }

    fn many<T>(&mut self, count: usize, mut one: impl FnMut(&mut Self) -> T) -> Vec<T> {
        (0..count).map(|_| one(self)).collect()
    }

    /// `length` random rows, with NULLs at every level. No level starts at the first row of its
    /// buffers.
    fn array(&mut self, data_type: &DataType, length: usize) -> ArrayRef {
        let before = 1 + self.below(3);
        let count = before + length;
        let nulls = Some(NullBuffer::from(self.many(count, |random| random.below(4) > 0)));
        let array: ArrayRef = match data_type {
            DataType::Null => Arc::new(NullArray::new(count)),
            DataType::Boolean => {
                let bits = self.many(count, |random| random.below(2) > 0);
                Arc::new(BooleanArray::new(bits.into(), nulls))
            }
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                let texts = self.many(count, |random| {
                    let length = random.below(20);
                    (random.below(4) > 0).then(|| "é, 中, 12-byte views".chars().take(length).collect::<String>())
                });
                match data_type {
                    DataType::Utf8 => Arc::new(StringArray::from(texts)),
                    DataType::LargeUtf8 => Arc::new(LargeStringArray::from(texts)),
                    _ => Arc::new(StringViewArray::from_iter(texts)),
                }
            }
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
                let texts = self.array(&DataType::Utf8, count);
                let values = texts.as_string::<i32>().iter().map(|text| text.map(str::as_bytes));
                match data_type {
                    DataType::Binary => Arc::new(BinaryArray::from_iter(values)),
                    DataType::LargeBinary => Arc::new(LargeBinaryArray::from_iter(values)),
                    _ => Arc::new(BinaryViewArray::from_iter(values)),
                }
            }
            DataType::Struct(fields) => {
                let columns = fields
                    .iter()
                    .map(|field| self.array(field.data_type(), count))
                    .collect();
                Arc::new(StructArray::new(fields.clone(), columns, nulls))
            }
            DataType::List(item) => self.lists::<i32>(item, count, nulls),
            DataType::LargeList(item) => self.lists::<i64>(item, count, nulls),
            DataType::ListView(item) => self.views::<i32>(item, count, nulls),
            DataType::LargeListView(item) => self.views::<i64>(item, count, nulls),
            DataType::FixedSizeList(item, size) => {
                let values = self.array(item.data_type(), count * size.as_usize());
                Arc::new(FixedSizeListArray::new(item.clone(), *size, values, nulls))
            }
            DataType::Dictionary(key, value) => {
                macro_rules! dictionary {
                    ($key:ty) => {
                        self.dictionary::<$key>(value, count, nulls)
                    };
                }
                downcast_integer! { key.as_ref() => (dictionary), _ => unreachable!() }
            }
            data_type => {
                let width = match data_type {
                    DataType::FixedSizeBinary(width) => width.as_usize(),
                    data_type => data_type.primitive_width().unwrap(),
                };
                let bytes = self.many(count * width, |random| u8::try_from(random.below(256)).unwrap());
                let values = ArrayData::builder(data_type.clone()).len(count).nulls(nulls);
                make_array(
                    values
                        .add_buffer(Buffer::from(bytes))
                        .align_buffers(true)
                        .build()
                        .unwrap(),
                )
            }
        };
        array.slice(before, length)
    }

    fn lists<O: OffsetSizeTrait>(&mut self, item: &FieldRef, count: usize, nulls: Option<NullBuffer>) -> ArrayRef {
        let lengths = self.many(count, |random| random.below(4));
        let values = self.array(item.data_type(), lengths.iter().sum());
        let offsets = OffsetBuffer::<O>::from_lengths(lengths);
        Arc::new(GenericListArray::new(item.clone(), offsets, values, nulls))
    }

    /// Lists that overlap, in any order.
    fn views<O: OffsetSizeTrait>(&mut self, item: &FieldRef, count: usize, nulls: Option<NullBuffer>) -> ArrayRef {
        let values = self.array(item.data_type(), 12);
        let offsets = self.many(count, |random| O::usize_as(random.below(9)));
        let sizes = self.many(count, |random| O::usize_as(random.below(4)));
        Arc::new(GenericListViewArray::new(
            item.clone(),
            offsets.into(),
            sizes.into(),
            values,
            nulls,
        ))
    }

    fn dictionary<K: ArrowDictionaryKeyType>(
        &mut self,
        value: &DataType,
        count: usize,
        nulls: Option<NullBuffer>,
    ) -> ArrayRef {
        let values = self.array(value, 5);
        let keys = self.many(count, |random| K::Native::usize_as(random.below(5)));
        Arc::new(DictionaryArray::new(
            PrimitiveArray::<K>::new(keys.into(), nulls),
            values,
        ))
    }

    /// Runs of rows below `length` that are empty, repeated, overlap or are NULL, and the row that
    /// each has.
    fn rows(&mut self, length: usize) -> (Rows, UInt64Array) {
        let (mut rows, mut indices) = (Rows::default(), Vec::new());
        for _ in 0..self.below(12) {
            let start = self.below(length);
            let count = self.below((length - start).min(20) + 1);
            if self.below(4) == 0 {
                rows.push(NULLS + rows.length, count);
                indices.extend(std::iter::repeat_n(None, count));
            } else {
                rows.push(start, count);
                indices.extend((start..start + count).map(|row| Some(u64::try_from(row).unwrap())));
            }
        }
        (rows, indices.into())
    }
}

fn item(data_type: &DataType) -> FieldRef {
    Arc::new(Field::new("item", data_type.clone(), true))
}

fn flat_types() -> Vec<DataType> {
    let units = [
        TimeUnit::Second,
        TimeUnit::Millisecond,
        TimeUnit::Microsecond,
        TimeUnit::Nanosecond,
    ];
    let mut types = vec![
        DataType::Null,
        DataType::Boolean,
        DataType::Utf8,
        DataType::LargeUtf8,
        DataType::Utf8View,
        DataType::Binary,
        DataType::LargeBinary,
        DataType::BinaryView,
        DataType::FixedSizeBinary(0),
        DataType::FixedSizeBinary(3),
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
        DataType::Decimal32(9, 2),
        DataType::Decimal64(18, -3),
        DataType::Decimal128(38, 9),
        DataType::Decimal256(76, 38),
        DataType::Date32,
        DataType::Date64,
        DataType::Time32(TimeUnit::Second),
        DataType::Time32(TimeUnit::Millisecond),
        DataType::Time64(TimeUnit::Microsecond),
        DataType::Time64(TimeUnit::Nanosecond),
        DataType::Interval(IntervalUnit::YearMonth),
        DataType::Interval(IntervalUnit::DayTime),
        DataType::Interval(IntervalUnit::MonthDayNano),
    ];
    types.extend(units.map(DataType::Duration));
    types.extend(units.map(|unit| DataType::Timestamp(unit, None)));
    types.extend(units.map(|unit| DataType::Timestamp(unit, Some("Europe/Stockholm".into()))));
    types
}

#[test]
fn copied_rows_are_those_that_arrow_takes() {
    let mut random = Random(1);
    let keys = [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
    ];
    for (flat, key) in flat_types().into_iter().zip(keys.iter().cycle()) {
        let dictionary = DataType::Dictionary(Box::new(key.clone()), Box::new(flat.clone()));
        let fields = vec![
            Field::new("flat", flat.clone(), true),
            Field::new("label", dictionary.clone(), true),
        ];
        let record = DataType::Struct(fields.into());
        let list = DataType::List(item(&record));
        let nested = DataType::Struct(vec![Field::new("list", list.clone(), true)].into());
        for data_type in [flat, dictionary, record, list, nested] {
            for _ in 0..40 {
                let length = 1 + random.below(60);
                let values = random.array(&data_type, length);
                let (rows, indices) = random.rows(length);
                let taken = take(&values, &indices, None).unwrap();
                assert_eq!(&rows.gather(&values).unwrap(), &taken, "{data_type} at {indices:?}");
            }
        }
    }
}

#[test]
fn lists_of_any_layout_are_copied_as_lists() {
    /// Each row, whatever the layout of its lists.
    fn texts(array: &ArrayRef) -> Vec<String> {
        let entries = list_entries(array);
        let text = |row| match &entries {
            _ if array.is_null(row) => "NULL".to_owned(),
            Some((values, entry)) => format!("{:?}", texts(&values.slice(entry(row).start, entry(row).len()))),
            None => format!("{:?}", array.slice(row, 1)),
        };
        (0..array.len()).map(text).collect()
    }
    let mut random = Random(2);
    let large = DataType::LargeList(item(&DataType::Int64));
    for value in [DataType::Int64, DataType::Utf8, DataType::Boolean, large] {
        let item = item(&value);
        for layout in [
            DataType::List(item.clone()),
            DataType::LargeList(item.clone()),
            DataType::ListView(item.clone()),
            DataType::LargeListView(item.clone()),
            DataType::FixedSizeList(item, 2),
        ] {
            for _ in 0..20 {
                let length = 1 + random.below(60);
                let lists = random.array(&layout, length);
                let (rows, indices) = random.rows(length);
                let all = texts(&lists);
                let row =
                    |index: Option<u64>| index.map_or_else(|| "NULL".to_owned(), |index| all[index.as_usize()].clone());
                let gathered = rows.gather(&lists).unwrap();
                assert_eq!(
                    texts(&gathered),
                    indices.iter().map(row).collect::<Vec<_>>(),
                    "{layout}"
                );

                // The fields of a struct get the types that its columns have now.
                let field = Field::new("list", layout.clone(), true);
                let records: ArrayRef = Arc::new(StructArray::new(vec![field].into(), vec![lists], None));
                assert_eq!(rows.gather(&records).unwrap().as_struct().column(0), &gathered);
            }
        }
    }
}

#[test]
fn one_run_shares_the_values() {
    let texts: ArrayRef = Arc::new(StringArray::from(vec!["outside", "first", "last", "outside"]));
    let nulls = NullBuffer::from(vec![true, true]);
    let shared = Rows::new(2, Some(&nulls), |row| row + 1).gather(&texts).unwrap();
    assert_eq!(&shared, &texts.slice(1, 2));
    let start = |array: &ArrayRef| array.as_string::<i32>().value_data().as_ptr();
    assert_eq!(start(&shared), start(&texts));
}

/// Repeating one value can make a small dictionary exceed 32-bit offsets. That is refused from the
/// keys alone, before gigabytes are copied into a buffer that could never be an array.
#[test]
fn more_bytes_than_the_offsets_address_are_refused() {
    let values: ArrayRef = Arc::new(StringArray::from(vec!["x".repeat(1 << 20)]));
    let refused = Rows::new(2048, None, |_| 0).gather(&values).unwrap_err();
    assert_eq!(refused.reason, "2147483648 bytes of values do not fit 32-bit offsets");
}
