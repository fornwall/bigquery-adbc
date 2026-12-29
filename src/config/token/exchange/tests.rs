use super::*;
use crate::config::DatabaseConfig;
use crate::config::document::ambient_file_credentials;
use crate::config::tests::TemporaryFile;
use crate::config::token::grant::Supplier;
use crate::test_support::credentials::authorized_user_json;
use crate::test_support::paused_runtime;

/// A file on a network share can take forever to read, as can a pipe that nobody writes to.
#[test]
fn a_read_that_hangs_has_no_company() {
    let pipe = TemporaryFile::pipe("read-that-hangs");
    let file = TemporaryFile::new("read-in-time", "text");
    let runtime = crate::runtime::new_runtime().unwrap();
    runtime.block_on(async {
        let exchange = Exchange::default();
        let read = |path: &str| {
            let path = path.to_owned();
            let exchange = &exchange;
            async move { exchange.read_file(Path::new(&path), false).await.unwrap() }
        };
        for path in [pipe.path(), file.path()] {
            let limit = Duration::from_millis(20);
            tokio::time::timeout(limit, read(path)).await.unwrap_err();
        }
        std::fs::write(pipe.path(), "").unwrap();
        assert_eq!(read(file.path()).await, "text");
    });
}

/// Refused credentials that cannot be read again stay refused, and the request does not wait for ever.
#[test]
fn reading_refused_credentials_again_is_given_up() {
    let file = TemporaryFile::new("reread-that-hangs", authorized_user_json().to_string());
    let credentials = ambient_file_credentials(&DatabaseConfig::default(), file.path().into(), "the file");
    let Ok((Supplier::File(ambient), _)) = credentials else {
        panic!("the file was not read");
    };
    paused_runtime().block_on(async {
        let exchange = Exchange::default();
        // What a read that hangs holds.
        let _reading = exchange.reading.clone().lock_owned().await;
        let started = Instant::now();
        assert!(!ambient.reread(&exchange).await);
        assert_eq!(started.elapsed().as_secs(), REQUEST_LIMIT.as_secs());
    });
}
