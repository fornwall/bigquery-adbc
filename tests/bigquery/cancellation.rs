//! Cancellation of running query jobs and result streams.

use std::time::{Duration, Instant};

use adbc_core::error::{Error, Status};
use adbc_core::options::OptionConnection;
use adbc_core::{Connection as _, Statement};
use adbc_driver_bigquery::BigQueryConnection;
use adbc_driver_bigquery::options::BigQueryStatementOption;
use arrow_array::RecordBatch;
use arrow_schema::ArrowError;

use crate::storage_read::storage_read_row_sequence;
use crate::support::{
    connect, connect_with_dataset, execute_sql, int64_column, outcome, prepare_query, project, query_i64, read_all,
    scratch_fixture, set_option, single_batch, strings,
};

/// Runs for hours but scans no bytes, so on-demand pricing bills nothing. BigQuery answers a plain
/// `COUNT(*)` of the join without computing it.
pub(crate) const CANCELLABLE_QUERY: &str = "SELECT MAX(FARM_FINGERPRINT(CONCAT(a, '-', b))) \
    FROM UNNEST(GENERATE_ARRAY(1, 300000)) AS a CROSS JOIN UNNEST(GENERATE_ARRAY(1, 300000)) AS b";

/// Polls `INFORMATION_SCHEMA` until the query job labelled `label` is in `state`, and returns its error
/// reason. A new job takes a moment to appear, and BigQuery acts on `jobs.cancel` later.
fn await_labelled_job(connection: &mut BigQueryConnection, label: &str, state: &str) -> String {
    let sql = format!(
        "SELECT IFNULL(error_result.reason, '') FROM `region-us`.INFORMATION_SCHEMA.JOBS_BY_PROJECT \
         WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR) \
         AND state = '{state}' \
         AND EXISTS (SELECT 1 FROM UNNEST(labels) AS l WHERE l.key = 'bigquery_adbc_test' AND l.value = '{label}')"
    );
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let (_, batches) = read_all(&mut prepare_query(connection, &sql));
        if let Some(job) = batches.iter().find(|batch| batch.num_rows() > 0) {
            return strings(job.column(0))[0].unwrap().to_owned();
        }
        assert!(Instant::now() < deadline, "no job labelled {label} reached {state}");
        std::thread::sleep(Duration::from_secs(1));
    }
}

/// A cancel ends the wait at once, and the job a while later. Until then BigQuery refuses to end the
/// transaction, which the driver knows only by the wording. So the rollback waits, and then the table
/// is free for others.
#[test]
#[ignore = "requires Google Cloud ADC and write access to the integration project scratch dataset"]
fn cancels_a_running_query_and_rolls_back() {
    let (table, _guard, mut other) = scratch_fixture("cancel");
    execute_sql(&mut other, &format!("CREATE TABLE `{table}` AS SELECT 1 AS value"));
    let update = format!("UPDATE `{table}` SET value = value + 1 WHERE true");
    let mut connection = connect_with_dataset();
    set_option(&mut connection, OptionConnection::AutoCommit, false);
    execute_sql(&mut connection, &update);

    let mut statement = prepare_query(&mut connection, CANCELLABLE_QUERY);
    let labels = format!(r#"{{"bigquery_adbc_test":"{table}"}}"#);
    set_option(&mut statement, BigQueryStatementOption::Labels, labels);
    // A failed check leaves the job uncancelled and the scope waiting for it.
    set_option(&mut statement, BigQueryStatementOption::JobTimeout, 300_000_i64);
    let cancellation = statement.get_cancel_handle();
    let failure = std::thread::scope(|scope| {
        let execution = scope.spawn(|| outcome(statement.execute()));
        await_labelled_job(&mut other, &table, "RUNNING");
        cancellation.try_cancel().unwrap();
        execution.join().unwrap().unwrap_err()
    });
    assert_eq!(failure.status, Status::Cancelled, "{failure}");
    connection.rollback().unwrap();
    assert_eq!(await_labelled_job(&mut other, &table, "DONE"), "stopped");
    execute_sql(&mut other, &update);
    assert_eq!(query_i64(&mut other, &format!("SELECT value FROM `{table}`")), 2);
}

/// adbc.h Cancel on a result stream, for both read paths: `CANCELLED` on the next read, a harmless
/// repeated Cancel, `INVALID_STATE` once the stream ended, and a statement that runs its next query
/// normally (dbt reuses a connection after a cancelled model). Executing a statement again
/// "invalidates any prior result sets", which fail in the same way rather than end early.
#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn cancels_a_result_stream_mid_read() {
    let assert_cancelled = |mut rest: Box<dyn Iterator<Item = Result<RecordBatch, ArrowError>>>| {
        let failure: Error = outcome(Ok(rest.next().into_iter())).unwrap_err();
        assert_eq!(failure.status, Status::Cancelled, "{failure}");
        assert!(rest.next().is_none(), "a cancelled stream ends after reporting it");
    };
    let mut connection = connect(project());
    for disabled in [true, false] {
        let mut statement = prepare_query(&mut connection, &storage_read_row_sequence(""));
        set_option(
            &mut statement,
            BigQueryStatementOption::UseStorageApiDisabledClient,
            disabled,
        );
        let cancellation = statement.get_cancel_handle();
        let mut reader = statement.execute().unwrap();
        assert!(reader.next().unwrap().unwrap().num_rows() > 0);
        cancellation.try_cancel().unwrap();
        cancellation.try_cancel().unwrap();
        assert_cancelled(Box::new(reader));
        assert_eq!(cancellation.try_cancel().unwrap_err().status, Status::InvalidState);

        let mut superseded = statement.execute().unwrap();
        assert!(superseded.next().unwrap().unwrap().num_rows() > 0);
        statement.set_sql_query("SELECT 1").unwrap();
        assert_eq!(int64_column(&[single_batch(&mut statement)]), [1]);
        assert_cancelled(Box::new(superseded));
    }
}
