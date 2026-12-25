use super::*;
use crate::config::tests::TemporaryFile;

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
