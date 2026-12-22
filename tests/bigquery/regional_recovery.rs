//! Drop real BigQuery submission responses to exercise recovery in a single region.

use std::io::{BufRead as _, Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use adbc_core::Statement as _;
use adbc_core::error::Status;
use adbc_driver_bigquery::BigQueryStatement;
use adbc_driver_bigquery::options::{BigQueryDatabaseOption, BigQueryStatementOption, QueryPriority};
use serde_json::Value;

use crate::support::{
    connect_at_location, connect_with, db_option, execute_sql, google_api, prepare_query, project, query_i64,
    report_failed_cleanup, scratch_table, set_option,
};

const REGION: &str = "asia-northeast1";
const WAIT: Duration = Duration::from_secs(90);

#[test]
#[ignore = "requires ADC and permission to create a disposable asia-northeast1 dataset"]
fn regional_recovery_survives_lost_submission_responses() {
    crate::backend::require_real_bigquery();
    let dataset = scratch_table("regional_recovery");
    let _delete_dataset = DeleteDataset(format!("/bigquery/v2/projects/{}/datasets/{dataset}", project()));
    let table = format!("{}.{dataset}.markers", project());
    let mut control = connect_at_location(project(), REGION);
    execute_sql(
        &mut control,
        &format!("CREATE SCHEMA `{dataset}` OPTIONS(location='{REGION}', default_table_expiration_days=1)"),
    );
    execute_sql(&mut control, &format!("CREATE TABLE `{table}` (marker STRING)"));

    for (loss, marker) in [(Loss::First, "conflict"), (Loss::Every, "listing")] {
        let proxy = Proxy::new(loss);
        let mut statement = proxy.statement(&format!("INSERT INTO `{table}` VALUES ('{marker}')"));
        assert_eq!(statement.execute_update().unwrap(), Some(1));
        assert_recovery(&proxy.finish(), loss);
        let count = format!("SELECT COUNT(*) FROM `{table}` WHERE marker = '{marker}'");
        assert_eq!(query_i64(&mut control, &count), 1, "recovery duplicated the mutation");
    }

    let proxy = Proxy::new(Loss::Cancel);
    // Reading the tiny regional table makes BigQuery infer its region. The generated cross join
    // leaves a window to cancel, without scanning a large billed table. BigQuery answers a bare
    // COUNT(*) over a cross join from the input row counts in well under a second, so the
    // predicate reads a column of every input to make the join run.
    let mut statement = proxy.statement(&format!(
        "SELECT COUNTIF(MOD(a * b + LENGTH(marker), 7) = 0) FROM `{table}` \
         CROSS JOIN UNNEST(GENERATE_ARRAY(1, 300000)) a \
         CROSS JOIN UNNEST(GENERATE_ARRAY(1, 300000)) b"
    ));
    let cancellation = statement.get_cancel_handle();
    let execution = thread::spawn(move || statement.execute_update());
    let reference = proxy.accepted.recv_timeout(WAIT).unwrap();
    // The caller does not wait for the submission, whose response the proxy holds and then drops:
    // finding the job to cancel starts with neither a response nor a location.
    cancellation.try_cancel().unwrap();
    assert_eq!(execution.join().unwrap().unwrap_err().status, Status::Cancelled);
    proxy.release.send(()).unwrap();
    let deadline = Instant::now() + WAIT;
    loop {
        let (status, job) = bigquery("GET", &job_path(&reference, ""), None).unwrap();
        assert_eq!(status, 200);
        if job["status"]["state"] == "DONE" {
            assert_eq!(job["status"]["errorResult"]["reason"], "stopped");
            break;
        }
        assert!(Instant::now() < deadline, "remote job survived cancellation");
        thread::sleep(Duration::from_millis(250));
    }
    assert_recovery(&proxy.finish(), Loss::Cancel);
}

struct DeleteDataset(String);

impl Drop for DeleteDataset {
    fn drop(&mut self) {
        let failure = match bigquery("DELETE", &format!("{}?deleteContents=true", self.0), None) {
            Ok((204 | 404, _)) => return,
            Ok((status, _)) => format!("HTTP {status}"),
            Err(error) => error.to_string(),
        };
        report_failed_cleanup(&format!("delete {}", self.0), &failure);
    }
}

/// Which responses to `jobs.insert` the proxy drops.
#[derive(Clone, Copy, PartialEq)]
enum Loss {
    First,
    Every,
    /// Every one, holding the first until the test releases it.
    Cancel,
}

#[derive(Debug)]
struct Record {
    method: String,
    path: String,
    request: Vec<u8>,
    status: u16,
    response: Value,
    dropped: bool,
}

impl Record {
    fn is_insert(&self) -> bool {
        self.method == "POST" && self.path.split('?').next().unwrap().ends_with("/jobs")
    }
}

fn assert_recovery(records: &[Record], loss: Loss) {
    let inserts: Vec<_> = records.iter().filter(|record| record.is_insert()).collect();
    let first = inserts.first().unwrap();
    assert_eq!(first.status, 200);
    let request: Value = serde_json::from_slice(&first.request).unwrap();
    let (requested, reference) = (&request["jobReference"], &first.response["jobReference"]);
    assert_eq!(requested["projectId"], project());
    assert!(requested.get("location").is_none());
    assert_eq!(reference["projectId"], project());
    assert_eq!(reference["location"], REGION);
    assert_eq!(reference["jobId"], requested["jobId"]);
    for replay in inserts.iter().skip(1) {
        assert_eq!(replay.request, first.request, "submission identity changed");
        assert_eq!(replay.status, 409, "the real service must reject the duplicate");
    }
    let dropped: Vec<_> = inserts.iter().map(|insert| insert.dropped).collect();
    let answered = |method: &str, status: u16, path: &str| {
        let mut matching = records.iter().filter(|r| r.method == method && r.status == status);
        matching.any(|record| record.path.starts_with(path))
    };
    assert!(
        answered("GET", 200, &job_path(reference, "")),
        "no successful regional job lookup"
    );
    let mut listings = records
        .iter()
        .filter(|r| r.method == "GET" && r.path.contains("/jobs?"));
    if loss == Loss::First {
        assert_eq!(dropped, [true, false]);
        assert!(
            listings.next().is_none(),
            "the duplicate's refusal already named the job"
        );
        return;
    }
    assert!(dropped.iter().all(|dropped| *dropped));
    let mut listed = listings
        .filter_map(|listing| listing.response["jobs"].as_array())
        .flatten();
    assert!(
        listed.any(|job| job["jobReference"] == *reference),
        "cross-region jobs.list never exposed the submitted job"
    );
    let mut unlocated = records
        .iter()
        .filter(|r| r.path.contains("/jobs/") && !r.path.contains("location="));
    assert!(
        unlocated.any(|lookup| lookup.method == "GET" && lookup.status == 404),
        "unlocated jobs.get unexpectedly found the regional job"
    );
    if loss == Loss::Cancel {
        assert_eq!(inserts.len(), 1, "cancelled submission was replayed");
        assert!(
            answered("POST", 200, &job_path(reference, "/cancel")),
            "no successful regional cancellation"
        );
    }
}

fn job_path(reference: &Value, action: &str) -> String {
    let [project, job, location] = ["projectId", "jobId", "location"].map(|key| reference[key].as_str().unwrap());
    format!("/bigquery/v2/projects/{project}/jobs/{job}{action}?location={location}")
}

fn bigquery(
    method: &str,
    path: &str,
    forwarded: Option<(http::HeaderMap, Vec<u8>)>,
) -> Result<(u16, Value), Box<dyn std::error::Error>> {
    assert!(path.starts_with(&format!("/bigquery/v2/projects/{}/", project())));
    let (status, body) = google_api(method, &format!("https://bigquery.googleapis.com{path}"), forwarded)?;
    let body = if body.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&body)?
    };
    Ok((status, body))
}

/// Forwards each request to BigQuery on its own thread, which returns what it saw.
struct Proxy {
    endpoint: String,
    /// The job of the first submission that BigQuery accepted.
    accepted: mpsc::Receiver<Value>,
    /// Drops the response that [`Loss::Cancel`] holds.
    release: mpsc::Sender<()>,
    workers: Arc<Mutex<Vec<thread::JoinHandle<Option<Record>>>>>,
}

impl Proxy {
    fn new(loss: Loss) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (accept, accepted) = mpsc::channel();
        let (release, released) = mpsc::channel();
        let released = Arc::new(Mutex::new(released));
        let submitted = Arc::new(AtomicBool::new(false));
        let workers = Arc::new(Mutex::new(Vec::new()));
        let started = workers.clone();
        // Accepts until the test process ends.
        thread::spawn(move || {
            for stream in listener.incoming() {
                let (accept, released, submitted) = (accept.clone(), released.clone(), submitted.clone());
                started.lock().unwrap().push(thread::spawn(move || {
                    let mut stream = stream.unwrap();
                    let (method, path, headers, request) = read_request(&mut stream)?;
                    let (status, response) = bigquery(&method, &path, Some((headers, request.clone()))).unwrap();
                    let mut record = Record { method, path, request, status, response, dropped: false };
                    if record.is_insert() {
                        let first = !submitted.swap(true, Ordering::Relaxed);
                        record.dropped = first || loss != Loss::First;
                        if first {
                            accept.send(record.response["jobReference"].clone()).unwrap();
                        }
                        if first && loss == Loss::Cancel {
                            released.lock().unwrap().recv_timeout(WAIT).unwrap();
                        }
                    }
                    if !record.dropped {
                        let body = record.response.to_string();
                        // The driver may have dropped the call.
                        let _ = write!(
                            stream,
                            "HTTP/1.1 {status} \r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                    }
                    Some(record)
                }));
            }
        });
        Self {
            endpoint,
            accepted,
            release,
            workers,
        }
    }

    fn statement(&self, sql: &str) -> BigQueryStatement {
        let mut connection = connect_with([
            db_option(BigQueryDatabaseOption::ProjectId, project()),
            db_option(BigQueryDatabaseOption::Endpoint, self.endpoint.as_str()),
        ]);
        let mut statement = prepare_query(&mut connection, sql);
        // Batch priority selects jobs.insert.
        set_option(&mut statement, BigQueryStatementOption::Priority, QueryPriority::Batch);
        // Ends the job even if the test fails before cancelling it.
        set_option(&mut statement, BigQueryStatementOption::JobTimeout, 120_000_i64);
        set_option(&mut statement, BigQueryStatementOption::DisableQueryCache, true);
        statement
    }

    fn finish(self) -> Vec<Record> {
        let workers = std::mem::take(&mut *self.workers.lock().unwrap());
        workers
            .into_iter()
            .filter_map(|worker| worker.join().unwrap())
            .collect()
    }
}

/// Reads one request, or nothing from a connection closed unused. Credentials are forwarded only to
/// the fixed BigQuery origin and never kept in a [`Record`].
fn read_request(stream: &mut TcpStream) -> Option<(String, String, http::HeaderMap, Vec<u8>)> {
    stream.set_read_timeout(Some(WAIT)).unwrap();
    let mut reader = std::io::BufReader::new(stream);
    let mut line = String::new();
    if reader.read_line(&mut line).unwrap() == 0 {
        return None;
    }
    let mut words = line.split_ascii_whitespace().map(str::to_owned);
    let (method, path) = (words.next().unwrap(), words.next().unwrap());
    let mut headers = http::HeaderMap::new();
    loop {
        line.clear();
        assert_ne!(reader.read_line(&mut line).unwrap(), 0);
        let Some((name, value)) = line.trim_end().split_once(": ") else {
            break;
        };
        headers.insert(name.parse::<http::HeaderName>().unwrap(), value.parse().unwrap());
    }
    assert!(!headers.contains_key("transfer-encoding"));
    headers.remove("host");
    headers.remove("connection");
    let length = headers
        .remove("content-length")
        .map_or(0, |length| length.to_str().unwrap().parse().unwrap());
    assert!(length <= 1_048_576, "unexpectedly large test request");
    let mut body = vec![0; length];
    reader.read_exact(&mut body).unwrap();
    Some((method, path, headers, body))
}
