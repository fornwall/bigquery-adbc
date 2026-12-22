# Types

## Reading

| BigQuery type | Arrow type |
| --- | --- |
| `INT64` | `Int64` |
| `FLOAT64` | `Float64` |
| `NUMERIC` | `Decimal128(38, 9)` |
| `BIGNUMERIC` | `Decimal256(76, 38)` |
| `BOOL` | `Boolean` |
| `STRING` | `Utf8` |
| `BYTES` | `Binary` |
| `DATE` | `Date32` |
| `DATETIME` | `Timestamp(Microsecond, None)` |
| `TIME` | `Time64(Microsecond)` |
| `TIMESTAMP` | `Timestamp(Microsecond, "UTC")` |
| `INTERVAL` | `Interval(MonthDayNano)` |
| `GEOGRAPHY` | `Utf8` holding well-known text, with extension type `geoarrow.wkt` |
| `JSON` | `Utf8`, with extension type `arrow.json` |
| `RANGE<T>` | `Struct<start: T, end: T>`. A NULL bound is unbounded. |
| `ARRAY<T>` | `List<T>` |
| `STRUCT<...>` | `Struct<...>` |

A column of any other type returns `NOT_IMPLEMENTED`. Leave it out of the query or cast it.

Two Arrow types cannot hold everything BigQuery can:

- An `INTERVAL` whose time part is longer than `2,562,047:47:16.854775` (about 292 years) returns
  `INVALID_DATA`. Cast it to `STRING` or select its parts.
- A `TIME`, `DATETIME` or `TIMESTAMP` column that declares more than six fractional digits returns
  `NOT_IMPLEMENTED`. Cast it to six digits or fewer.

## Writing

[Query parameters](PARAMETERS.md#type-mapping) and [bulk ingest](INGEST.md#creating-a-table) accept
more Arrow types than reading produces, such as small integers, large strings and dictionaries.
BigQuery stores times with microsecond precision. Nanosecond timestamps and datetimes are rounded
down, also before 1970. Nanosecond times and intervals are truncated towards zero.

### Choosing a BigQuery type

A plain Arrow string becomes a `STRING`. Field metadata named `BIGQUERY:type` selects another type
that fits, such as `JSON`:

```python
import pyarrow as pa

pa.field("doc", pa.string(), metadata={"BIGQUERY:type": "JSON"})
pa.field("area", pa.string(), metadata={"BIGQUERY:type": "GEOGRAPHY"})
pa.field("price", pa.decimal128(10, 2), metadata={"BIGQUERY:type": "BIGNUMERIC"})
pa.field(
    "valid",
    pa.struct([("start", pa.date32()), ("end", pa.date32())]),
    metadata={"BIGQUERY:type": "RANGE<DATE>"},
)
```

Use GoogleSQL names, so `INT64` and `STRUCT`, not `INTEGER` and `RECORD`. A type that cannot
describe the Arrow field returns `INVALID_ARGUMENT`, and an unknown one `NOT_IMPLEMENTED`. If a list
and its item disagree, the item's metadata wins. The extension types `arrow.json` and `geoarrow.wkt`
also select `JSON` and `GEOGRAPHY`, and `BIGQUERY:type` wins if both are present.

Results carry the same metadata, so data read from BigQuery can be bound or ingested again without
losing its types.

### Decimals

`NUMERIC` holds up to 29 digits before the decimal point and 9 after it. `BIGNUMERIC` holds 38 of
each, and values up to about 5.8 × 10³⁸. The driver picks the smaller type that fits the Arrow
type's precision and scale, whatever its width in bits. `BIGQUERY:type` overrides the choice. A
negative scale is converted exactly to scale zero.

Values must fit the precision that the Arrow type declares, but `Decimal256(76, 38)` takes everything
that `BIGNUMERIC` holds. An append goes by the
[column's own type](INGEST.md#appending-to-an-existing-table) instead.

## Field metadata

| Key | Present on | Value |
| --- | --- | --- |
| `BIGQUERY:type` | Every field | The GoogleSQL type, such as `INT64`, `ARRAY<STRING>` or `` STRUCT<`a` INT64> `` |
| `BIGQUERY:max_length` | Table columns declared as `STRING(L)` or `BYTES(L)` | The length |
| `BIGQUERY:precision`, `BIGQUERY:scale` | Table columns declared as `NUMERIC(P, S)` or `BIGNUMERIC(P, S)` | The numbers. The Arrow type keeps its full width. |
| `Description` | Columns with a description | The description |
| `Collation` | Columns with a collation | The collation |
| `PolicyTags` | Columns with policy tags | JSON, as in `{"names":["..."]}` |
| `Type`, `Repeated`, `MaxLength` | As applicable | BigQuery's REST type name, `true` for an array, and the length. dbt and clients of the Go driver read these. |

An array has `ARRAY<T>` on the list field and `T` on its item, and a declared size is on the list
field. Query results do not declare a decimal precision or scale, because BigQuery does not report
them. `GEOGRAPHY` fields also carry GeoArrow metadata: coordinate system EPSG:4326 with spherical
edges.
