use adbc_core::error::Status;
use adbc_core::{Connection as _, Statement as _};

use super::{region_segment, resource_path, resource_segment};
use crate::options::{BigQueryDatabaseOption, BigQueryStatementOption as Key};
use crate::test_support::UNREACHABLE_ENDPOINT;
use crate::test_support::driver::{test_connection_with, test_statement};
use crate::test_support::errors::assert_failure;
use crate::test_support::options::set_option;

/// A half-configured operation stays selected, so that executing it names the option it is missing
/// rather than a missing query.
#[test]
fn a_half_configured_operation_names_the_option_it_is_missing() {
    for (configured, missing) in [
        (&[Key::CreateBatchParent][..], Key::CreateBatchBatchYml),
        (&[Key::CreateBatchBatchYml], Key::CreateBatchParent),
        (&[Key::DataprocSubmitJobClusterName], Key::DataprocSubmitJobGcsPath),
        (&[Key::DataprocSubmitJobGcsPath], Key::DataprocSubmitJobClusterName),
        (
            &[Key::DataprocSubmitJobClusterName, Key::DataprocSubmitJobGcsPath],
            Key::DataprocComputeRegion,
        ),
        (&[Key::WriteGcsContent], Key::WriteGcsBucket),
        (&[Key::WriteGcsContent, Key::WriteGcsBucket], Key::WriteGcsObjectName),
        (&[Key::NotebookExecuteJobParent], Key::NotebookExecuteJobGscPath),
        (
            &[
                Key::NotebookExecuteJobParent,
                Key::NotebookExecuteJobGscPath,
                Key::NotebookExecuteJobGscBucket,
                Key::NotebookExecuteJobModelFileName,
                Key::NotebookExecuteJobProject,
                Key::NotebookExecuteJobRegion,
            ],
            Key::CreateBatchBatchId,
        ),
    ] {
        let mut statement = test_statement();
        for &option in configured {
            set_option(&mut statement, option, "configured");
        }
        let failure = statement.execute_update().unwrap_err();
        assert_failure(&failure, Status::InvalidState, &[missing.as_str(), "is required"]);
    }
}

/// These values reach the request path, and the region also the host, so one that would redirect
/// the request is refused.
#[test]
fn resource_options_that_would_redirect_the_request_are_refused() {
    let key = Key::CreateBatchParent;
    let path = "projects/p/locations/eu";
    assert_eq!(resource_path(path, key).unwrap(), path);
    for value in [
        "projects/p/locations/eu?alt=media",
        "projects/p#fragment",
        "projects/%70",
        "projects/p locations",
        "projects\\evil.example",
        "../..",
        "projects/p/../../batches",
        "projects/./p",
        "/projects/p",
        "projects/p/",
    ] {
        let failure = resource_path(value, key).unwrap_err();
        assert_failure(&failure, Status::InvalidArguments, &[key.as_str()]);
    }

    assert_eq!(resource_segment("exec-project", key).unwrap(), "exec-project");
    for value in ["exec/project", "evil.example\\"] {
        let failure = resource_segment(value, key).unwrap_err();
        assert_failure(&failure, Status::InvalidArguments, &[key.as_str()]);
    }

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
        let failure = region_segment(value, key).unwrap_err();
        assert_failure(&failure, Status::InvalidArguments, &[key.as_str()]);
    }
}

/// Every option that reaches a URL is checked before any request. Nothing listens on the port, so
/// a request that did escape would fail differently.
#[test]
fn each_resource_option_is_checked_before_a_request() {
    const BATCH: &[(Key, &str)] = &[
        (Key::CreateBatchParent, "projects/p/locations/eu"),
        (Key::CreateBatchBatchYml, "pyspark_batch: {}"),
        (Key::DataprocComputeRegion, "eu"),
    ];
    const CLUSTER_JOB: &[(Key, &str)] = &[
        (Key::DataprocSubmitJobClusterName, "cluster"),
        (Key::DataprocSubmitJobGcsPath, "gs://b/m.py"),
        (Key::DataprocComputeRegion, "eu"),
    ];
    const NOTEBOOK: &[(Key, &str)] = &[
        (Key::NotebookExecuteJobParent, "projects/p/locations/eu"),
        (Key::NotebookExecuteJobGscPath, "gs://b/m.py"),
        (Key::NotebookExecuteJobGscBucket, "b"),
        (Key::NotebookExecuteJobModelFileName, "m.py"),
        (Key::NotebookExecuteJobProject, "p"),
        (Key::NotebookExecuteJobRegion, "eu"),
        (Key::CreateBatchBatchId, "run"),
    ];
    for (options, checked, value) in [
        (BATCH, Key::CreateBatchParent, "projects/p?alt=media"),
        (BATCH, Key::DataprocComputeRegion, "attacker.example\\"),
        (CLUSTER_JOB, Key::DataprocProject, "a/b"),
        (NOTEBOOK, Key::NotebookExecuteJobParent, "projects/p?alt=media"),
        (NOTEBOOK, Key::NotebookExecuteJobProject, "data project"),
        (NOTEBOOK, Key::NotebookExecuteJobRegion, "attacker.example\\"),
        (NOTEBOOK, Key::NotebookExecuteJobTemplateId, "../../other"),
        (&[(Key::WriteGcsObjectName, "m.py")], Key::WriteGcsBucket, ".."),
        (&[(Key::WriteGcsObjectName, "m.py")], Key::WriteGcsBucket, "a/b"),
    ] {
        let services = [
            BigQueryDatabaseOption::GcsEndpoint,
            BigQueryDatabaseOption::DataprocEndpoint,
            BigQueryDatabaseOption::VertexEndpoint,
        ];
        let mut connection = test_connection_with(
            UNREACHABLE_ENDPOINT,
            services.map(|service| (service.into(), UNREACHABLE_ENDPOINT.into())),
        );
        let mut statement = connection.new_statement().unwrap();
        for &(option, value) in options.iter().chain(&[(checked, value)]) {
            set_option(&mut statement, option, value);
        }
        let failure = statement.execute_update().unwrap_err();
        assert_failure(&failure, Status::InvalidArguments, &[checked.as_str()]);
    }
}
