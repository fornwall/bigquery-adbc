use serde_json::{Value, json};

use super::*;

/// The JSON that `cell` was read from, without its envelopes and with all scalars as strings.
fn value(rows: &RestRows, cell: Cell) -> Value {
    let values = |span| {
        rows.cells(span)
            .iter()
            .map(|&cell| value(rows, cell))
            .collect::<Vec<_>>()
    };
    match cell {
        Cell::Null => Value::Null,
        Cell::Text(span) => str::from_utf8(rows.text(span)).unwrap().into(),
        Cell::Array(span) => values(span).into(),
        Cell::Record(span) => json!({ "f": values(span) }),
    }
}

/// The JSON of every row, as [`value`] shows it.
fn values(batches: &[RestRows]) -> Vec<Value> {
    let rows = |batch: &RestRows| {
        let width = batch.table.len() / batch.len();
        let row = |row| {
            batch.table[row * width..][..width]
                .iter()
                .map(|&cell| value(batch, cell))
        };
        (0..batch.len())
            .map(|index| json!({ "f": row(index).collect::<Vec<_>>() }))
            .collect::<Vec<_>>()
    };
    batches.iter().flat_map(rows).collect()
}

fn read(json: &str) -> std::result::Result<Vec<Value>, String> {
    let batches = read_rows(json.to_owned()).map_err(|malformed| malformed.to_string())?;
    Ok(values(&batches))
}

#[test]
fn reads_values_by_position() {
    for (row, expected) in [
        (
            r#"{"f":[{"v":"text"},{"v":true},{"v":-7},{"v":1.25E+2},{"v":null},{"v":""}]}"#,
            json!(["text", "true", "-7", "1.25E+2", null, ""]),
        ),
        (r#"{"f":[]}"#, json!([])),
        (r#"{"f":[{"v":[]},{"v":{"f":[]}}]}"#, json!([[], {"f": []}])),
        (
            r#"{"f":[{"v":[{"v":"a"},{"v":null}]},{"v":{"f":[{"v":"b"},{"v":[{"v":{"f":[{"v":"1"}]}}]}]}}]}"#,
            json!([["a", null], {"f": ["b", [{"f": ["1"]}]]}]),
        ),
        // Whitespace, and members that BigQuery might add.
        (
            " { \"kind\" : {\"f\":[1,{\"]\":\"}\"}]} ,\n\"f\" : [ { \"x\":null, \"v\" :\t\"ok\" , \"y\":[] } ] , \"z\":7 } ",
            json!(["ok"]),
        ),
    ] {
        assert_eq!(read(&format!("[{row}]")).unwrap(), [json!({ "f": expected })], "{row}");
        // A row leaves nothing behind that moves the values of the next.
        let twice = [json!({ "f": expected }), json!({ "f": expected })];
        assert_eq!(read(&format!("[{row},{row}]")).unwrap(), twice, "{row}");
    }
    assert_eq!(read(" [ ] ").unwrap(), [json!(null); 0]);
}

/// Strings are scanned eight bytes at a time, so every offset of an escape and of the end matters.
#[test]
fn reads_strings_as_serde_json_does() {
    for escape in ["", "\"", "\\", "\n\r\t\u{8}\u{c}\0/", "é🦀\u{10ffff}", "\u{a2}\u{dc}"] {
        for (before, after) in (0..18).flat_map(|before| [0, 1, 8].map(|after| (before, after))) {
            let text = format!("{}{escape}{}", "x".repeat(before), "y".repeat(after));
            let ascii: String = text.encode_utf16().map(|unit| format!("\\u{unit:04X}")).collect();
            for encoded in [serde_json::to_string(&text).unwrap(), format!("\"{ascii}\"")] {
                let rows = read(&format!(r#"[{{"f":[{{"v":{encoded}}}]}}]"#)).unwrap();
                assert_eq!(rows, [json!({ "f": [text] })], "{encoded}");
            }
        }
    }
    assert_eq!(read(r#"[{"f":[{"v":"\/"}]}]"#).unwrap(), [json!({ "f": ["/"] })]);
}

#[test]
fn malformed_rows_are_refused_without_their_values() {
    for (json, expected) in [
        ("", "an array of rows at byte 0"),
        ("null", "an array of rows at byte 0"),
        (r#""secret""#, "an array of rows at byte 0"),
        ("[", "an object at byte 1"),
        ("[[]]", "an object at byte 1"),
        ("[{}]", "an object with a member `f` or `v` at byte 3"),
        (r#"[{"f":null}]"#, "an array of cells at byte 6"),
        (r#"[{"f":["secret"]}]"#, "an object at byte 7"),
        (r#"[{"f":[{}]}]"#, "an object with a member `f` or `v` at byte 9"),
        (r#"[{"f":[{"v":secret}]}]"#, "a JSON value at byte 12"),
        (r#"[{"f":[{"v":}]}]"#, "a JSON value at byte 12"),
        (r#"[{"f":[{"v":"secret"#, "the end of a string at byte 19"),
        (r#"[{"f":[{"v":"secret\"#, "an escape sequence at byte 19"),
        (r#"[{"f":[{"v":"secret\x"}]}]"#, "an escape sequence at byte 19"),
        (r#"[{"f":[{"v":"\u12G4"}]}]"#, "a Unicode escape at byte 13"),
        (r#"[{"f":[{"v":"\u+123"}]}]"#, "a Unicode escape at byte 13"),
        (r#"[{"f":[{"v":"\udc00"}]}]"#, "a Unicode escape at byte 13"),
        (r#"[{"f":[{"v":"\ud83e\u0041"}]}]"#, "a Unicode escape at byte 13"),
        (
            r#"[{"f":[{"v":"1"} {"v":"2"}]}]"#,
            "a comma or the end of the cells at byte 17",
        ),
        (r#"[{"f":[{"v":"1"}]"#, "a comma or the end of an object at byte 17"),
        (r#"[{"f":[]},]"#, "an object at byte 10"),
        (
            r#"[{"f":[{"v":"1"}]},{"f":[]}]"#,
            "as many cells as in the row before at byte 27",
        ),
        (r#"[{"f":[]}"#, "a comma or the end of the rows at byte 9"),
    ] {
        assert_eq!(read(json).unwrap_err(), format!("expected {expected}"), "{json}");
    }
    let nested = |levels| format!(r#"[{{"f":[{}{}]}}]"#, r#"{"v":["#.repeat(levels), "]}".repeat(levels));
    read(&nested(MAX_DEPTH - 1)).unwrap();
    assert!(read(&nested(100_000)).unwrap_err().contains("less nesting"));
}

/// The rows leave the response in order, in batches of at most [`BATCH_SIZE`], each of which is
/// charged for its own values.
#[test]
fn takes_the_rows_out_of_a_response() {
    const WIDE: usize = 1 << 20;
    for count in [0, 1, BATCH_SIZE, BATCH_SIZE + 1, 2 * BATCH_SIZE + 1] {
        let rows: Vec<_> = (0..count)
            .map(|index| json!({"f": [{"v": index.to_string()}]}))
            .collect();
        let body = json!({"kind": {"rows": [1]}, "rows": rows, "totalRows": "7"})
            .to_string()
            .into();
        let (batches, rest) = take_rows(&body).unwrap();
        assert!(batches.iter().rev().skip(1).all(|batch| batch.len() == BATCH_SIZE));
        assert!(batches.iter().all(|batch| (1..=BATCH_SIZE).contains(&batch.len())));
        let sent: Vec<_> = (0..count).map(|index| json!({ "f": [index.to_string()] })).collect();
        assert_eq!(values(&batches), sent);
        let expected = json!({"kind": {"rows": [1]}, "rows": null, "totalRows": "7"});
        assert_eq!(serde_json::from_slice::<Value>(&rest).unwrap(), expected);
    }
    for body in ["{}", r#"{"jobComplete":true}"#] {
        let body = Bytes::from_static(body.as_bytes());
        let (rows, rest) = take_rows(&body).unwrap();
        assert!(rows.is_empty() && *rest == *body, "{body:?}");
    }
    // serde_json accepts the last one, whose rows must not go missing.
    for body in ["", "[]", r#"{"a":"#, r#"{"a":"\ud800","rows":[{"f":[]}]}"#] {
        take_rows(&Bytes::from_static(body.as_bytes())).unwrap_err();
    }

    let body = format!(
        r#"{{"rows":[{{"f":[{{"v":"{}"}}]}}{}]}}"#,
        "x".repeat(WIDE),
        r#",{"f":[{"v":null}]}"#.repeat(2 * BATCH_SIZE - 1),
    );
    let body = body.into();
    let (batches, _) = take_rows(&body).unwrap();
    let charges: Vec<_> = batches.iter().map(RestRows::allocated_bytes).collect();
    assert!(charges[0] > WIDE && charges[1] < WIDE / 16, "{charges:?}");
}
