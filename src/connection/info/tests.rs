use std::collections::HashSet;

use adbc_core::constants;
use adbc_core::options::InfoCode;
use adbc_core::schemas;
use arrow_array::{Array, BooleanArray, Int64Array, StringArray, UInt32Array, UnionArray};

use super::{TABLE_TYPES, info, info_reader, table_types_reader};
use crate::test_support::arrow::typed;

/// Every code is reported once, in order, with its value in the union member of its type.
#[test]
fn info_returns_all_known_codes_with_standard_schema() {
    let mut reader = info_reader(None).unwrap();
    assert_eq!(reader.schema(), schemas::GET_INFO_SCHEMA.clone());
    let batch = reader.next().unwrap().unwrap();
    assert!(reader.next().is_none());
    let names = typed::<UInt32Array>(batch.column(0)).values();
    assert_eq!(names.len(), info("").len());
    assert!(names.is_sorted_by(|name, next| name < next), "{names:?}");

    let values = typed::<UnionArray>(batch.column(1));
    let strings = typed::<StringArray>(values.child(0));
    let booleans = typed::<BooleanArray>(values.child(1));
    let integers = typed::<Int64Array>(values.child(2));
    let at = |code: u32| values.value_offset(names.iter().position(|name| *name == code).unwrap());
    let arrow_version = format!("v{}", arrow_array::ARROW_VERSION);
    for (code, expected) in [
        (constants::ADBC_INFO_VENDOR_NAME, "Google BigQuery"),
        (constants::ADBC_INFO_VENDOR_VERSION, "v2"),
        (constants::ADBC_INFO_DRIVER_ARROW_VERSION, &arrow_version),
        (504, "`"),
    ] {
        assert_eq!(strings.value(at(code)), expected);
    }
    // A recognized code with no value is a null row; adbc.h omits only unrecognized codes.
    for code in [
        constants::ADBC_INFO_VENDOR_ARROW_VERSION,
        constants::ADBC_INFO_VENDOR_SUBSTRAIT_MIN_VERSION,
        constants::ADBC_INFO_VENDOR_SUBSTRAIT_MAX_VERSION,
    ] {
        assert!(strings.is_null(at(code)), "code {code}");
    }
    assert!(booleans.value(at(constants::ADBC_INFO_VENDOR_SQL)));
    assert!(!booleans.value(at(constants::ADBC_INFO_VENDOR_SUBSTRAIT)));
    assert_eq!(
        integers.value(at(constants::ADBC_INFO_DRIVER_ADBC_VERSION)),
        i64::from(constants::ADBC_VERSION_1_1_0)
    );
}

/// A requested code the driver does not answer is omitted, as adbc.h requires of unrecognized
/// codes, including the XDBC ones it leaves out: 513 (SQL_SEARCH_STRING_ESCAPE) escapes catalog
/// search patterns, which ADBC defines as unescapable; 537 (SQL_STORED_PROCEDURES_SUPPORTED) asks
/// about the JDBC `{call ...}` syntax, which GoogleSQL's `CALL` is not; 554
/// (SQL_MAX_CATALOG_NAME_LENGTH) has no uniform limit for modern and legacy domain-scoped projects.
#[test]
fn info_filters_and_ignores_unknown_codes() {
    let requested = HashSet::from([
        InfoCode::DriverName,
        InfoCode::Other(10_042),
        InfoCode::VendorSql,
        InfoCode::Other(503),
        InfoCode::Other(504),
        InfoCode::Other(513),
        InfoCode::Other(537),
        InfoCode::Other(554),
    ]);
    let batch = info_reader(Some(&requested)).unwrap().next().unwrap().unwrap();
    let names = typed::<UInt32Array>(batch.column(0));
    assert_eq!(
        names.values(),
        &[constants::ADBC_INFO_VENDOR_SQL, constants::ADBC_INFO_DRIVER_NAME, 504]
    );
}

#[test]
fn table_types_use_standard_schema() {
    let mut reader = table_types_reader().unwrap();
    assert_eq!(reader.schema(), schemas::GET_TABLE_TYPES_SCHEMA.clone());
    let batch = reader.next().unwrap().unwrap();
    let values = typed::<StringArray>(batch.column(0));
    assert_eq!(values.iter().flatten().collect::<Vec<_>>(), TABLE_TYPES);
    assert!(reader.next().is_none());
}
