//! Bound query parameters, positional and named, scalar and composite.

use std::sync::Arc;

use adbc_core::error::Status;
use adbc_core::{Connection, Statement};
use adbc_driver_bigquery::options::{BigQueryStatementOption, QueryPriority, WriteDisposition};
use adbc_driver_bigquery::{BigQueryConnection, BigQueryStatement};
use arrow_array::types::Int64Type;
use arrow_array::{
    Array, BooleanArray, Int64Array, ListArray, NullArray, RecordBatch, RecordBatchReader, StructArray, new_null_array,
};
use arrow_buffer::NullBuffer;

use crate::support::{
    TYPE_SAMPLES, batch_of, column, connect, connect_at_location, connect_with_dataset_at, count_rows, execute_failure,
    execute_sql, int64_batch, int64_column, prepare_query, project, query_batch, schema_without_job_metadata,
    scratch_tables, set_option, single_batch, strings, typed,
};

fn named_parameter_query(connection: &mut BigQueryConnection, sql: &str) -> BigQueryStatement {
    let mut statement = prepare_query(connection, sql);
    set_option(&mut statement, BigQueryStatementOption::ParameterMode, "named");
    statement
}

/// A result binds back as parameters BigQuery reads as the same values and types, whether they are
/// sent to `jobs.query` or, for a batch query, to `jobs.insert`.
#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn results_bind_back_as_equal_parameters() {
    let mut connection = connect_at_location("US");
    let original = query_batch(&mut connection, &format!("SELECT {TYPE_SAMPLES}"));
    let schema = original.schema();
    let echo = schema.fields().iter().map(|field| format!("@{0} AS {0}", field.name()));
    let sql = format!("SELECT {}", echo.collect::<Vec<_>>().join(", "));
    for priority in [QueryPriority::Interactive, QueryPriority::Batch] {
        let mut statement = named_parameter_query(&mut connection, &sql);
        set_option(&mut statement, BigQueryStatementOption::Priority, priority);
        statement.bind(original.clone()).unwrap();
        let echoed = single_batch(&mut statement);

        assert_eq!(echoed.schema().fields(), schema.fields());
        for (index, field) in schema.fields().iter().enumerate() {
            // Compared as data, by which NaN equals itself.
            let [echoed, original] = [&echoed, &original].map(|batch| batch.column(index).to_data());
            assert_eq!(echoed, original, "{}", field.name());
        }
    }
}

/// The parameter schema a dry run infers binds back: a NULL of each inferred field's Arrow type is
/// a parameter of the type BigQuery inferred, so the query that typed them type-checks again.
#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn inferred_schemas_bind_back_as_typed_nulls() {
    const COMPARISONS: [(&str, &str); 18] = [
        ("integer", "$ = 1"),
        ("float", "$ = 1.5"),
        ("boolean", "$ = TRUE"),
        ("text", "$ = 'x'"),
        ("bytes", "$ = b'x'"),
        ("date", "$ = DATE '2020-01-01'"),
        ("time", "$ = TIME '00:00:00'"),
        ("civil", "$ = DATETIME '2020-01-01 00:00:00'"),
        ("instant", "$ = TIMESTAMP '2020-01-01 00:00:00+00'"),
        ("numeric", "$ = NUMERIC '1.5'"),
        ("bignumeric", "$ = BIGNUMERIC '1.5'"),
        ("interval", "$ = INTERVAL 1 DAY"),
        ("period", "$ = RANGE(DATE '2020-01-01', NULL)"),
        ("document", "JSON_TYPE($) = 'null'"),
        ("place", "ST_X($) = 1"),
        ("record", "$ = STRUCT(1 AS a, 'x' AS b)"),
        ("records", "ARRAY_LENGTH(IF(TRUE, $, [STRUCT(1 AS a)])) = 1"),
        ("integers", "ARRAY_LENGTH(IF(TRUE, $, [1])) = 1"),
    ];
    let mut connection = connect(project());
    for named in [true, false] {
        let placeholder = |name| if named { format!("@{name}") } else { "?".to_owned() };
        let comparisons = COMPARISONS.map(|(name, sql)| sql.replace('$', &placeholder(name)));
        let sql = format!("SELECT [{}]", comparisons.join(", "));
        let mut statement = if named {
            named_parameter_query(&mut connection, &sql)
        } else {
            prepare_query(&mut connection, &sql)
        };
        statement.prepare().unwrap();
        let schema = Arc::new(statement.get_parameter_schema().unwrap());
        assert!(schema.fields().iter().all(|field| field.name().is_empty() != named));
        let nulls = schema.fields().iter().map(|field| new_null_array(field.data_type(), 1));
        statement
            .bind(RecordBatch::try_new(schema.clone(), nulls.collect()).unwrap())
            .unwrap();
        let comparisons = typed::<ListArray>(single_batch(&mut statement).column(0)).value(0);
        assert_eq!(typed::<BooleanArray>(&comparisons).null_count(), 18, "{schema:?}");
    }
}

#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn empty_and_null_composites_stay_distinct() {
    let mut connection = connect(project());
    let mut statement = named_parameter_query(
        &mut connection,
        "SELECT TO_JSON_STRING([ARRAY_LENGTH(@empty_array) = 0, @null_array IS NULL, \
         ARRAY_LENGTH(@nested.xs) = 0, TO_JSON_STRING(@empty_record) = '{}', @null_record IS NULL])",
    );
    let array = |values: Option<[Option<i64>; 0]>| ListArray::from_iter_primitive::<Int64Type, _, _>([values]);
    let nested = StructArray::from(batch_of([column("xs", array(Some([])))]));
    let null = NullBuffer::new_null(1);
    let parameters = batch_of([
        column("empty_array", array(Some([]))),
        column("null_array", array(None)),
        column("nested", nested),
        column("empty_record", StructArray::new_empty_fields(1, None)),
        column("null_record", StructArray::new_empty_fields(1, Some(null))),
    ]);
    statement.bind(parameters).unwrap();
    assert_eq!(
        strings(single_batch(&mut statement).column(0)),
        [Some("[true,true,true,true,true]")]
    );
}

/// BigQuery counts no parameters: it ignores bound ones that the SQL never references. It matches
/// names ignoring ASCII case only: `@A` finds a field named `a`, while `é` and `É`, or `ß` and
/// `SS`, are separate parameters that the driver must not refuse as duplicates.
#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn placeholders_find_their_parameters() {
    let mut connection = connect(project());
    let columns = ["a", "é", "É", "ß", "SS", "unused"].into_iter().zip(1..);
    let parameters = batch_of(columns.map(|(name, value)| column(name, Int64Array::from(vec![value]))));
    for mut statement in [
        named_parameter_query(&mut connection, "SELECT [@A, @`é`, @`É`, @`ß`, @SS]"),
        prepare_query(&mut connection, "SELECT [?, ?, ?, ?, ?]"),
    ] {
        statement.bind(parameters.clone()).unwrap();
        let values = typed::<ListArray>(single_batch(&mut statement).column(0)).value(0);
        assert_eq!(typed::<Int64Array>(&values).values(), &[1, 2, 3, 4, 5]);
    }
}

/// The driver recognizes these refusals by BigQuery's wording and says what to change.
#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn refused_placeholders_say_what_to_change() {
    let mut connection = connect(project());
    let integer = || Some(int64_batch("x", vec![1]));
    let untyped = Some(batch_of([column("x", NullArray::new(1))]));
    for (named, sql, parameters, refusal, remedy) in [
        (
            false,
            "SELECT @x + 1",
            integer(),
            "Named parameters are not supported at [1:8]",
            "; set bigquery.query.parameter_mode to \"named\"",
        ),
        (
            true,
            "SELECT ? + 1",
            integer(),
            "Positional parameters are not supported at [1:8]",
            "; set bigquery.query.parameter_mode to \"positional\"",
        ),
        (
            false,
            "SELECT ? + 1",
            None,
            "Positional parameters are not supported at [1:8]",
            "; no parameters are bound to the statement",
        ),
        (
            false,
            "SELECT ARRAY_LENGTH(?)",
            untyped,
            "STRING",
            "; bound parameter 0 \"x\" is an Arrow Null field, which binds as a STRING NULL",
        ),
        (
            false,
            "SELECT ?, ?",
            integer(),
            "Query parameter number 2 is not defined (1 provided)",
            "",
        ),
        (true, "SELECT @x, @y", integer(), "Query parameter 'y' not found", ""),
    ] {
        let mut statement = if named {
            named_parameter_query(&mut connection, sql)
        } else {
            prepare_query(&mut connection, sql)
        };
        if let Some(parameters) = parameters {
            statement.bind(parameters).unwrap();
        }
        let (status, message) = execute_failure(&mut statement);
        assert_eq!(status, Status::InvalidArguments, "{message}");
        assert!(message.contains(refusal) && message.contains(remedy), "{message}");
    }
}

/// Every bound row has run when `execute` returns, for DML and for a query writing to an explicit
/// destination: neither returns rows, so a caller has no reason to read its stream.
#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn executes_every_bound_row_before_execute_returns() {
    let mut connection = connect_with_dataset_at("US");
    let ([target, destination], _drop_tables) = scratch_tables(["multi_row_dml", "bound_destination"]);
    execute_sql(&mut connection, &format!("CREATE TABLE `{target}` (a INT64)"));
    let insert = prepare_query(&mut connection, &format!("INSERT INTO `{target}` (a) VALUES (?)"));
    let mut select = prepare_query(&mut connection, "SELECT ? AS value");
    set_option(
        &mut select,
        BigQueryStatementOption::DestinationTable,
        destination.as_str(),
    );
    set_option(
        &mut select,
        BigQueryStatementOption::WriteDisposition,
        WriteDisposition::WriteAppend,
    );
    for (mut statement, table) in [(insert, &target), (select, &destination)] {
        statement.bind(int64_batch("", vec![1, 2, 3])).unwrap();
        drop(statement.execute().unwrap());
        assert_eq!(count_rows(&mut connection, table), 3, "{table}");
    }
}

#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn each_bound_row_is_a_partition() {
    let mut connection = connect(project());
    let mut statement = prepare_query(&mut connection, "SELECT ? AS value");
    statement.bind(int64_batch("", vec![7, 8])).unwrap();
    let result = statement.execute_partitions().unwrap();
    assert_eq!(result.rows_affected, 2);
    let values = result.partitions.iter().map(|partition| {
        let reader = connection.read_partition(partition).unwrap();
        assert_eq!(schema_without_job_metadata(&reader.schema()), result.schema);
        int64_column(&reader.collect::<Result<Vec<_>, _>>().unwrap())
    });
    assert_eq!(values.collect::<Vec<_>>(), [[7], [8]]);
}
