use adbc_core::error::Status;
use adbc_core::{Connection as _, Statement as _};

use super::{region_segment, resource_path, resource_segment};
use crate::options::{BigQueryDatabaseOption, BigQueryStatementOption};
use crate::test_support::UNREACHABLE_ENDPOINT;
use crate::test_support::driver::test_connection_with;
use crate::test_support::errors::{assert_failure, assert_message};
use crate::test_support::options::set_option;

/// These options are interpolated into the request path, and the region into the regional
/// host as well, so a value that would redirect the request is refused instead. The region is
/// held to the region-name alphabet rather than a list of characters a URL parser treats
/// specially.
#[test]
fn resource_options_that_would_redirect_the_request_are_refused() {
    let refused = |result: adbc_core::error::Result<&str>, key: BigQueryStatementOption, value| {
        let error = result.unwrap_err();
        assert_eq!(error.status, Status::InvalidArguments, "{value:?}");
        assert_message(&error, &[key.as_str()]);
    };
    let key = BigQueryStatementOption::CreateBatchParent;
    assert_eq!(
        resource_path("projects/p/locations/eu", key).unwrap(),
        "projects/p/locations/eu"
    );
    for value in [
        "projects/p/locations/eu?alt=media",
        "projects/p#fragment",
        "projects/%70",
        "projects/p locations",
        // The WHATWG URL parser reqwest uses ends a special scheme's host at a backslash.
        "projects\\evil.example",
        // A relative segment reshapes the path it is placed in rather than naming anything.
        "../..",
        "projects/p/../../batches",
        "projects/./p",
        "/projects/p",
        "projects/p/",
    ] {
        refused(resource_path(value, key), key, value);
    }

    let key = BigQueryStatementOption::DataprocProject;
    assert_eq!(resource_segment("exec-project", key).unwrap(), "exec-project");
    for value in ["exec/project", "evil.example\\"] {
        refused(resource_segment(value, key), key, value);
    }

    let key = BigQueryStatementOption::DataprocComputeRegion;
    assert_eq!(region_segment("us-central1", key).unwrap(), "us-central1");
    for value in [
        "",
        "us-central1/../europe-west1",
        // `https://attacker.example\-dataproc.googleapis.com` has host `attacker.example`.
        "attacker.example\\",
        "attacker.example",
        "user@attacker.example",
        "us-central1:8080",
    ] {
        refused(region_segment(value, key), key, value);
    }

    // No request carries a token to a host the option chose. Nothing listens on the port, so a
    // request that did escape would fail differently.
    let mut connection = test_connection_with(
        UNREACHABLE_ENDPOINT,
        [(
            BigQueryDatabaseOption::DataprocEndpoint.into(),
            UNREACHABLE_ENDPOINT.into(),
        )],
    );
    let mut statement = connection.new_statement().unwrap();
    for (option, value) in [
        (BigQueryStatementOption::CreateBatchParent, "projects/p/locations/eu"),
        (BigQueryStatementOption::CreateBatchBatchYml, "pyspark_batch: {}"),
        (key, "attacker.example\\"),
    ] {
        set_option(&mut statement, option, value);
    }
    let error = statement.execute_update().unwrap_err();
    assert_failure(&error, Status::InvalidArguments, &[key.as_str()]);
}
