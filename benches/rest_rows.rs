//! Microbenchmark for a REST result page: decoding its JSON rows, then converting them to Arrow.

mod support;

use adbc_driver_bigquery::internals::{rest_convert_rows, rest_decode_rows, rest_schema};
use bytes::Bytes;
use serde_json::{Value, json};

use support::{print_header, run_case};

fn main() {
    print_header();
    for rows in [1, 32, 1024] {
        run_page("narrow", rows, &integers_and_strings(2));
        run_page("wide", rows, &integers_and_strings(16));
        run_page("typed", rows, &typed());
    }
}

/// One column of a page: its name, type, and the `v` of its cell in every row.
type Column = (String, &'static str, Value);

/// Alternating INTEGER and STRING columns, which measure the builders: decoding either is a copy.
fn integers_and_strings(count: usize) -> Vec<Column> {
    (0..count)
        .map(|index| {
            let (kind, cell) = if index.is_multiple_of(2) {
                ("INTEGER", "42")
            } else {
                ("STRING", "small REST value")
            };
            (format!("column_{index}"), kind, cell.into())
        })
        .collect()
}

/// One column of every type whose decoding does real work for each cell.
fn typed() -> Vec<Column> {
    [
        ("timestamp_value", "TIMESTAMP", json!("1593676800123456")),
        ("date_value", "DATE", json!("2020-07-02")),
        ("time_value", "TIME", json!("12:34:56.789012")),
        ("datetime_value", "DATETIME", json!("2020-07-02T12:34:56.789012")),
        ("numeric_value", "NUMERIC", json!("12345.678901")),
        (
            "bignumeric_value",
            "BIGNUMERIC",
            json!("12345678901234567890.12345678901234567890"),
        ),
        // Sixteen bytes, so the base64 is padded.
        ("bytes_value", "BYTES", json!("c21hbGwgUkVTVCBieXRlcyE=")),
        ("interval_value", "INTERVAL", json!("1-2 3 4:05:06.789123")),
        (
            "struct_value",
            "RECORD",
            json!({"f": [{"v": "42"}, {"v": "small REST value"}, {"v": "0.500000"}]}),
        ),
        (
            "array_value",
            "INTEGER",
            json!([{"v": "0"}, {"v": "1"}, {"v": "2"}, {"v": "3"}]),
        ),
    ]
    .map(|(name, kind, cell)| (name.to_owned(), kind, cell))
    .into()
}

fn run_page(name: &str, row_count: usize, columns: &[Column]) {
    let fields: Vec<_> = columns
        .iter()
        .map(|(name, kind, cell)| {
            let mode = if cell.is_array() { "REPEATED" } else { "REQUIRED" };
            let children = if cell.is_object() {
                json!([
                    {"name": "id", "type": "INTEGER", "mode": "REQUIRED"},
                    {"name": "label", "type": "STRING", "mode": "REQUIRED"},
                    {"name": "weight", "type": "NUMERIC", "mode": "REQUIRED"},
                ])
            } else {
                json!([])
            };
            json!({"name": name, "type": kind, "mode": mode, "fields": children})
        })
        .collect();
    let schema = json!({"fields": fields}).to_string();
    let schema = rest_schema(schema.as_bytes()).expect("the benchmark schema converts");
    let cells: Vec<_> = columns.iter().map(|(_, _, cell)| json!({"v": cell})).collect();
    let page = Bytes::from(Value::from(vec![json!({"f": cells}); row_count]).to_string());

    let decode = || rest_decode_rows(page.clone()).expect("the benchmark page decodes");
    // Production runs the two stages on different threads, so they are timed separately.
    run_case(&format!("{name}/decode"), row_count, || (), |()| decode());
    run_case(&format!("{name}/convert"), row_count, decode, |rows| {
        rest_convert_rows(&rows, &schema).expect("the benchmark rows convert")
    });
}
