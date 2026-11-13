//! Query and dbt option overhead, with no HTTP or server work.

mod support;

use adbc_core::{Connection as _, Database as _, Driver as _, Optionable as _};
use adbc_driver_bigquery::benchmark::{QueryRequestFixture, QueryResultFixture};
use adbc_driver_bigquery::{BigQueryDatabaseOption, BigQueryDriver, BigQueryStatementOption};
use support::{print_header, run_case};

fn main() {
    print_header();
    let database = BigQueryDriver::try_new()
        .expect("the benchmark runtime starts")
        .new_database_with_opts([(
            BigQueryDatabaseOption::AuthenticationType.into(),
            "anonymous".to_owned().into(),
        )])
        .expect("the anonymous database initializes");
    let mut connection = database
        .new_connection()
        .expect("the benchmark connection opens");
    for views in [1, 16, 256] {
        let mut statement = connection
            .new_statement()
            .expect("the benchmark statement opens");
        let payload: serde_json::Map<_, _> = (0..views)
            .map(|index| {
                (
                    format!("benchmark-project.analytics.view_{index:04}"),
                    serde_json::json!([
                        {"project": "benchmark-project", "dataset": "raw"},
                        {"project": "benchmark-project", "dataset": "staging"},
                    ]),
                )
            })
            .collect();
        let option = BigQueryStatementOption::AuthorizeViewToDatasets;
        statement
            .set_option(
                option.into(),
                serde_json::Value::Object(payload).to_string().into(),
            )
            .expect("the benchmark authorization parses");
        run_case(
            "dbt/authorization-get",
            views,
            || (),
            |()| {
                statement
                    .get_option_string(option.into())
                    .expect("the authorization serializes")
            },
        );
    }
    for sql_bytes in [65, 1024, 65536] {
        let fixture = QueryRequestFixture::new(sql_bytes);
        run_case(
            &format!("query/planning-{sql_bytes}"),
            0,
            || (),
            |()| fixture.plan(),
        );
        run_case(
            &format!("query/request-{sql_bytes}"),
            0,
            || (),
            |()| fixture.encode(),
        );
    }
    let fixture = QueryResultFixture::new(0);
    run_case("query/client", 0, || (), |()| fixture.job_client());
    for rows in [0, 1, 32, 1024] {
        let fixture = QueryResultFixture::new(rows);
        run_case("query/decode", rows, || (), |()| fixture.decode());
        run_case(
            "query/read",
            rows,
            || fixture.decode(),
            |input| fixture.read(input),
        );
        run_case(
            "query/complete",
            rows,
            || (),
            |()| fixture.read(fixture.decode()),
        );
    }
}
