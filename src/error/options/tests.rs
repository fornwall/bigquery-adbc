use super::*;
use adbc_core::error::Status;

#[test]
fn a_refused_setter_is_not_implemented_and_a_getter_not_found() {
    for key in [
        "bigquery.auth_typ",
        "bigquery.query.priority",
        "bigquery.query.results_format",
        "adbc.ingest.mode",
        "username",
        "whatever",
    ] {
        let status = option_set_refusal("database", key).status;
        assert_eq!(status, Status::NotImplemented, "{key}");
        assert_eq!(option_get_refusal("database", key).status, Status::NotFound, "{key}");
    }
}

/// Only a key close enough to be a typo gets a suggestion, which can be an option of another object.
#[test]
fn an_unknown_option_gets_a_suggestion_or_orientation() {
    let spelled = |kind: &str| {
        format!(
            "; this driver takes the ADBC standard {kind} options plus its own, which are \
             spelled bigquery.* or adbc.bigquery.*"
        )
    };
    for (kind, key, guidance) in [
        (
            "database",
            "bigquery.auth_typ",
            "; did you mean \"bigquery.auth_type\"?".to_owned(),
        ),
        (
            "statement",
            "bigquery.query.prioritty",
            "; did you mean \"bigquery.query.priority\"?".to_owned(),
        ),
        (
            "database",
            "bigquery.query.timeout",
            "; did you mean the statement option \"bigquery.query.job_timeout\"?".to_owned(),
        ),
        (
            "connection",
            "adbc.bigquery.nope",
            "; no BigQuery connection option has that name".to_owned(),
        ),
        ("database", "query.prioirty", spelled("database")),
        ("driver", "whatever", spelled("driver")),
    ] {
        let expected = format!("unknown BigQuery {kind} option {key:?}{guidance}");
        assert_eq!(option_set_refusal(kind, key).message, expected);
        assert_eq!(option_get_refusal(kind, key).message, expected);
    }
}

/// An alias counts too: the caller's mistake is the object.
#[test]
fn an_option_of_another_object_is_answered_with_that_object() {
    for (kind, key, owner) in [
        ("database", "bigquery.query.priority", "a BigQuery statement"),
        ("connection", "bigquery.auth_type", "a BigQuery database"),
        ("connection", "adbc.bigquery.sql.auth_type", "a BigQuery database"),
        ("connection", "uri", "an ADBC database"),
        ("database", "adbc.connection.catalog", "an ADBC connection"),
        ("statement", "adbc.connection.autocommit", "an ADBC connection"),
        ("connection", "adbc.ingest.mode", "an ADBC statement"),
        ("connection", crate::options::OPTION_BIND_BY_NAME, "an ADBC statement"),
    ] {
        let scope = owner.rsplit(' ').next().unwrap();
        let expected = format!("unsupported BigQuery {kind} option {key:?}; that is {owner} option, so");
        assert_eq!(
            option_set_refusal(kind, key).message,
            format!("{expected} set it on the {scope}")
        );
        assert_eq!(
            option_get_refusal(kind, key).message,
            format!("{expected} read it from the {scope}")
        );
    }
    let two = option_get_refusal("database", "bigquery.query.unordered_read").message;
    assert!(
        two.ends_with("connection or statement option, so read it from one of those"),
        "{two}"
    );
}

/// A statement has defaults of its own, so a read of the connection's project or dataset names them.
#[test]
fn a_statement_read_of_the_project_names_its_default() {
    for (key, default) in [
        ("adbc.bigquery.sql.project_id", "bigquery.query.default_project_id"),
        ("bigquery.dataset_id", "bigquery.query.default_dataset_id"),
    ] {
        let read = option_get_refusal("statement", key).message;
        assert!(read.contains(&format!("read {default}")), "{read}");
        let set = option_set_refusal("statement", key).message;
        assert!(set.ends_with("so set it on the database"), "{set}");
    }
}

/// Either prefix and any case will do. A key that only starts like a refused one is unknown.
#[test]
fn a_known_but_unsupported_option_says_why() {
    let legacy = "; that is a legacy SQL option, and this driver runs GoogleSQL only";
    let credentials = "; BigQuery has no username/password authentication; set bigquery.auth_type \
                       and the credential option it names, such as bigquery.auth.credentials";
    let progress = "; adbc.statement.exec.progress and adbc.statement.exec.max_progress are \
                    read-only; read them with AdbcStatementGetOptionDouble while an execute runs";
    let job_mode = "; ordinary queries allow optional job creation; partitioned execution requires a job";
    let arrow = "; inline Arrow query results are not implemented; results arrive as REST rows or \
                 an LZ4-compressed Storage Read stream";
    for (kind, key, reason) in [
        ("database", "username", credentials),
        ("database", "password", credentials),
        ("statement", "adbc.statement.exec.progress", progress),
        ("statement", "adbc.statement.exec.max_progress", progress),
        ("statement", "bigquery.query.use_legacy_sql", legacy),
        ("statement", "adbc.bigquery.sql.query.use_legacy_sql", legacy),
        ("statement", "BigQuery.Query.Disable_Flattened_Results", legacy),
        (
            "statement",
            "bigquery.query.allow_large_results",
            "; that is a legacy SQL option, and this driver runs GoogleSQL only, which needs no \
             flag for large results",
        ),
        (
            "connection",
            "adbc.bigquery.sql.query.result_buffer_size",
            "; the driver buffers results within a fixed memory budget; use \
             bigquery.query.prefetch_concurrency to bound REST conversions in flight",
        ),
        (
            "database",
            "bigquery.bulk_ingest.compression",
            "; Storage Write appends are always sent uncompressed",
        ),
        ("connection", "bigquery.query.job_creation_mode", job_mode),
        ("connection", "bigquery.query.results_format", arrow),
        (
            "connection",
            "bigquery.query.arrow_serialization_options.buffer_compression",
            arrow,
        ),
    ] {
        assert_eq!(
            option_set_refusal(kind, key).message,
            format!("unsupported BigQuery {kind} option {key:?}{reason}")
        );
    }
    assert!(
        option_set_refusal("statement", "bigquery.query.use_legacy")
            .message
            .starts_with("unknown BigQuery statement option")
    );
}

/// Such as a value passed as the key. It is not compared with options of another length, which would
/// take minutes in a debug build.
#[test]
fn a_huge_unknown_key_is_refused_at_once() {
    let key = format!("bigquery.{}", "x".repeat(4 << 20));
    let started = std::time::Instant::now();
    let failure = option_set_refusal("database", &key);
    let elapsed = started.elapsed();
    assert!(elapsed < std::time::Duration::from_secs(5), "{elapsed:?}");
    assert!(failure.message.ends_with("no BigQuery database option has that name"));
}

#[test]
fn edit_distance_counts_single_character_edits() {
    assert_eq!(edit_distance("", ""), 0);
    assert_eq!(edit_distance("abc", ""), 3);
    assert_eq!(edit_distance("", "abc"), 3);
    assert_eq!(edit_distance("abc", "abc"), 0);
    assert_eq!(edit_distance("kitten", "sitting"), 3);
    assert_eq!(edit_distance("flaw", "lawn"), 2);
}
