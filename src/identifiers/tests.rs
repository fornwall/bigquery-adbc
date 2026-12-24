use adbc_core::error::Status;

use super::{ProjectIdentifier, validate_dataset_id, validate_table_id};
use crate::test_support::errors::{assert_failure, assert_message_omits};

/// BigQuery decides which projects exist. Only what would change the request path is refused, without
/// echoing it, since it may be a misdirected secret.
#[test]
fn project_identifiers_refuse_only_unsafe_values() {
    for value in [
        "example.com:project",
        "123456789012",
        "A_-",
        "a b?c#d%e",
        "\u{e5}\u{85}",
        "...",
    ] {
        assert_eq!(ProjectIdentifier::try_new(value).unwrap().as_str(), value);
    }
    for value in [
        "",
        ".",
        "..",
        "SECRET/x",
        "SECRET\\x",
        "SECRET\0",
        "SECRET\n",
        "SECRET\u{7f}",
    ] {
        let error = ProjectIdentifier::try_new_from("the bigquery.project_id option", value).unwrap_err();
        assert_failure(&error, Status::InvalidArguments, &["the bigquery.project_id option"]);
        assert_message_omits(&error, &["SECRET"]);
    }
}

#[test]
fn dataset_ids_are_validated_completely() {
    for valid in ["", "dataset", "Sample_Dataset1"] {
        validate_dataset_id("BigQuery dataset ID", valid).unwrap();
    }
    for invalid in [
        "dataset-name",
        "dataset.name",
        "valid_prefix' OR 1=1",
        &"a".repeat(1025),
    ] {
        assert_eq!(
            validate_dataset_id("BigQuery dataset ID", invalid).unwrap_err().status,
            Status::InvalidArguments
        );
    }
}

/// The ingest target and the destination-table option share one validator; each rejection names
/// its own subject.
#[test]
fn table_ids_are_validated_under_their_subject() {
    for valid in ["table", "table$20240101", "a table with spaces", "\u{e5}", "...", "a.b"] {
        validate_table_id("BigQuery table ID", valid).unwrap();
    }
    // BigQuery's limit is 1,024 UTF-8 bytes (verified live), here 512 two-byte characters.
    validate_table_id("BigQuery table ID", &"\u{e5}".repeat(512)).unwrap();

    let long = "t".repeat(1025);
    let wide = "\u{e5}".repeat(513);
    let shape = "cannot contain slashes or control characters";
    let dots = "cannot be \".\" or \"..\"";
    for (value, expected) in [
        ("", "cannot be empty"),
        ("path/segment", shape),
        ("tab\tulated", shape),
        // A name a request URL cannot carry: parsing resolves the segment away rather than
        // asking for the table. A name that merely contains a dot is untouched, above.
        (".", dots),
        ("..", dots),
        (&long, "is 1025 bytes long in UTF-8; it cannot exceed 1,024 bytes"),
        (&wide, "is 1026 bytes long in UTF-8; it cannot exceed 1,024 bytes"),
    ] {
        for subject in [
            "BigQuery table ID",
            "the table ID in BigQuery option bigquery.query.destination_table",
        ] {
            let failure = validate_table_id(subject, value).unwrap_err();
            assert_eq!(failure.status, Status::InvalidArguments);
            assert_eq!(failure.message, format!("{subject} {expected}"));
        }
    }
}
