use adbc_core::error::Status;

use crate::pipeline::QueryResultOptions;
use crate::rest::jobs::JobReference;

use super::{decode_partition, encode_partition};
use crate::test_support::errors::assert_failure;

/// The descriptor carries the creating statement's result options, so its partitions read the
/// way its `ExecuteQuery` results would. It keeps every spelling of a project.
#[test]
fn a_descriptor_round_trips_its_job_and_options() {
    let changed = QueryResultOptions {
        prefetch_concurrency: 3,
        use_storage_read: false,
        unordered_read: true,
    };
    for (project, location, options) in [
        ("billing-project", Some("europe-north1"), QueryResultOptions::default()),
        ("123456789012", None, changed),
        ("example.com:project", Some("US"), changed),
    ] {
        let reference = JobReference::new(project, location, "adbc_job_123".to_owned());
        let descriptor = encode_partition(&reference, options).unwrap();
        assert_eq!(decode_partition(&descriptor).unwrap(), (reference, options));
    }
}

/// Each refusal names the defect, because the descriptor is opaque to the caller holding it.
#[test]
fn partition_descriptors_reject_invalid_data() {
    let encode = |project: &str, job_id: &str, prefetch_concurrency| {
        let options = QueryResultOptions {
            prefetch_concurrency,
            ..QueryResultOptions::default()
        };
        encode_partition(&JobReference::new(project, None, job_id.to_owned()), options).unwrap()
    };
    let descriptor = encode("project", "job", 10);
    for (invalid, expected) in [
        (Vec::new(), "invalid header"),
        (b"SQBQJOB\x02".to_vec(), "invalid header"),
        (descriptor[..descriptor.len() - 1].to_vec(), "damaged contents"),
        ([&descriptor[..], b"trailing"].concat(), "damaged contents"),
        (encode("project", "", 10), "job ID must not be empty"),
        (encode("project", "..", 10), "job ID must not be empty"),
        (encode("project", "job", 0), "its prefetch concurrency is not positive"),
        (
            encode("path/segment", "job", 10),
            "BigQuery project identifier from the partition descriptor",
        ),
    ] {
        let failure = decode_partition(&invalid).unwrap_err();
        assert_failure(&failure, Status::InvalidArguments, &[expected]);
    }
}
