//! The bodies of media uploads.
//!
//! [`multipart_related`] (buffered) and [`multipart_related_file`] (streamed) build them, and
//! [`UploadProgress`] tells when one has stopped moving.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use adbc_core::error::Result;
use futures_core::Stream as _;
use tokio::io::AsyncReadExt as _;
use tokio_util::io::ReaderStream;

use crate::error::invalid_argument;

/// An HTTP request body and its exact wire length.
///
/// The body may be reusable bytes or a one-shot stream. Retrying callers build a fresh
/// request per attempt from their own bytes; a streamed CSV upload reopens its file for each.
pub(crate) struct RequestBody {
    pub(super) body: reqwest::Body,
    pub(super) content_length: u64,
}

impl<T: Into<bytes::Bytes>> From<T> for RequestBody {
    fn from(body: T) -> Self {
        let body = body.into();
        Self {
            content_length: body.len() as u64,
            body: body.into(),
        }
    }
}

/// A streamed CSV multipart body: prefix, file, closing boundary, and the exact bytes remaining.
struct MultipartRelatedFileBody {
    prefix: Option<bytes::Bytes>,
    media: ReaderStream<tokio::io::Take<tokio::fs::File>>,
    closing: bytes::Bytes,
    remaining: u64,
}

impl MultipartRelatedFileBody {
    fn frame(&mut self, bytes: bytes::Bytes) -> http_body::Frame<bytes::Bytes> {
        self.remaining = self
            .remaining
            .checked_sub(bytes.len() as u64)
            .expect("a streamed multipart chunk cannot exceed the body's declared remaining size");
        http_body::Frame::data(bytes)
    }
}

impl http_body::Body for MultipartRelatedFileBody {
    type Data = bytes::Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<http_body::Frame<Self::Data>, Self::Error>>> {
        if let Some(prefix) = self.prefix.take() {
            return Poll::Ready(Some(Ok(self.frame(prefix))));
        }
        if self.remaining == 0 {
            return Poll::Ready(None);
        }
        match ready!(Pin::new(&mut self.media).poll_next(context)) {
            Some(Ok(bytes)) => Poll::Ready(Some(Ok(self.frame(bytes)))),
            Some(Err(source)) => {
                self.remaining = 0;
                Poll::Ready(Some(Err(source)))
            }
            None if self.remaining == self.closing.len() as u64 => {
                let closing = std::mem::take(&mut self.closing);
                Poll::Ready(Some(Ok(self.frame(closing))))
            }
            None => {
                self.remaining = 0;
                Poll::Ready(Some(Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "BigQuery CSV seed file ended before its recorded length; \
                     the file may have been truncated during upload",
                ))))
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.remaining == 0
    }

    fn size_hint(&self) -> http_body::SizeHint {
        http_body::SizeHint::with_exact(self.remaining)
    }
}

/// The largest frame a watched upload hands the transport at once, so that a buffered body
/// reports progress as the transport drains it rather than once for its whole length.
const UPLOAD_FRAME_BYTES: usize = 64 * 1024;

/// When a media upload last made progress.
pub(super) struct UploadProgress {
    started: tokio::time::Instant,
    /// Milliseconds after `started`.
    moved: AtomicU64,
}

impl UploadProgress {
    pub(super) fn start() -> Arc<Self> {
        Arc::new(Self {
            started: tokio::time::Instant::now(),
            moved: AtomicU64::new(0),
        })
    }

    /// `body`, recording here each frame the transport takes from it.
    pub(super) fn watch(self: &Arc<Self>, body: reqwest::Body) -> reqwest::Body {
        reqwest::Body::wrap(WatchedUpload {
            body,
            pending: bytes::Bytes::new(),
            progress: self.clone(),
        })
    }

    fn touch(&self) {
        let elapsed = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.moved.store(elapsed, Ordering::Relaxed);
    }

    /// Completes once `timeout` passes without progress.
    ///
    /// The transport takes body frames only as it sends them, so a frame taken is progress; after
    /// the last one, the same window bounds the wait for the response headers.
    pub(super) async fn stalled(&self, timeout: Duration) {
        loop {
            let moved = Duration::from_millis(self.moved.load(Ordering::Relaxed));
            let deadline = self.started + moved + timeout;
            if tokio::time::Instant::now() >= deadline {
                return;
            }
            tokio::time::sleep_until(deadline).await;
        }
    }
}

/// A media upload body that records each frame the transport takes from it.
struct WatchedUpload {
    body: reqwest::Body,
    /// The rest of the frame `body` last produced, handed on [`UPLOAD_FRAME_BYTES`] at a time.
    pending: bytes::Bytes,
    progress: Arc<UploadProgress>,
}

impl WatchedUpload {
    fn taken<T>(&self, polled: T) -> Poll<T> {
        self.progress.touch();
        Poll::Ready(polled)
    }
}

impl http_body::Body for WatchedUpload {
    type Data = bytes::Bytes;
    type Error = reqwest::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<http_body::Frame<Self::Data>, Self::Error>>> {
        let this = &mut *self;
        if this.pending.is_empty() {
            match ready!(Pin::new(&mut this.body).poll_frame(context)) {
                Some(Ok(frame)) => match frame.into_data() {
                    Ok(data) => this.pending = data,
                    Err(frame) => return this.taken(Some(Ok(frame))),
                },
                // The end of the body starts the wait for the response.
                other => return this.taken(other),
            }
        }
        let length = this.pending.len().min(UPLOAD_FRAME_BYTES);
        let data = this.pending.split_to(length);
        this.taken(Some(Ok(http_body::Frame::data(data))))
    }

    fn is_end_stream(&self) -> bool {
        self.pending.is_empty() && self.body.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        let inner = self.body.size_hint();
        let pending = self.pending.len() as u64;
        let mut hint = http_body::SizeHint::new();
        if let Some(upper) = inner.upper() {
            hint.set_upper(upper.saturating_add(pending));
        }
        hint.set_lower(inner.lower().saturating_add(pending));
        hint
    }
}

/// Builds a `multipart/related` body: a JSON metadata part followed by one media part.
///
/// Both media uploads (`jobs.insert` for a CSV seed, `objects.insert` for a python-model source)
/// use this shape. `boundary` is not searched for in the parts; callers derive it from
/// [`crate::rest::jobs::next_identity`], whose random bits collide only by chance.
pub(crate) fn multipart_related(boundary: &str, metadata: &[u8], media: &[u8], media_content_type: &str) -> Vec<u8> {
    let (prefix, closing) = multipart_framing(boundary, metadata, media_content_type);
    let mut body = Vec::with_capacity(prefix.len() + media.len() + closing.len());
    body.extend_from_slice(&prefix);
    body.extend_from_slice(media);
    body.extend_from_slice(&closing);
    body
}

/// The bytes before and after the media part, shared by the buffered and streamed builders.
/// `src/dbt/csv_seed/tests.rs` checks that the two agree byte for byte.
fn multipart_framing(boundary: &str, metadata: &[u8], media_content_type: &str) -> (bytes::Bytes, bytes::Bytes) {
    let opening = format!("--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n");
    let separator = format!("\r\n--{boundary}\r\nContent-Type: {media_content_type}\r\n\r\n");
    let mut prefix = Vec::with_capacity(opening.len() + metadata.len() + separator.len());
    prefix.extend_from_slice(opening.as_bytes());
    prefix.extend_from_slice(metadata);
    prefix.extend_from_slice(separator.as_bytes());
    (
        bytes::Bytes::from(prefix),
        bytes::Bytes::from(format!("\r\n--{boundary}--\r\n")),
    )
}

/// Streams a `multipart/related` body around an already-open file.
///
/// Only the prefix and closing boundary are allocated; the file is read in 64 KiB chunks as
/// reqwest sends. It is capped at `media_length`, so the declared `Content-Length` stays exact if
/// the file grows during the upload.
pub(crate) fn multipart_related_file(
    boundary: &str,
    metadata: &[u8],
    media: std::fs::File,
    media_length: u64,
    media_content_type: &str,
) -> Result<RequestBody> {
    let (prefix, closing) = multipart_framing(boundary, metadata, media_content_type);
    let framing_length = (prefix.len() + closing.len()) as u64;
    let content_length = framing_length
        .checked_add(media_length)
        .ok_or_else(|| invalid_argument("BigQuery CSV seed multipart body exceeds the HTTP content-length limit"))?;

    let media = ReaderStream::with_capacity(tokio::fs::File::from_std(media).take(media_length), 64 * 1024);
    let body = reqwest::Body::wrap(MultipartRelatedFileBody {
        prefix: Some(prefix),
        media,
        closing,
        remaining: content_length,
    });
    Ok(RequestBody { body, content_length })
}

#[cfg(test)]
mod tests {
    use adbc_core::error::Status;
    use http_body::Body as _;

    use super::multipart_related_file;

    /// The file is read only as the body is sent. One that shrank meanwhile fails the upload before the
    /// closing boundary, so that BigQuery cannot load part of it.
    #[test]
    fn a_truncated_file_ends_the_upload_unclosed() {
        let runtime = crate::runtime::new_runtime().unwrap();
        let path = std::env::temp_dir().join(crate::rest::jobs::next_identity("csv-truncated"));
        std::fs::write(&path, b"id\n1\n2\n").unwrap();
        let file = std::fs::File::open(&path).unwrap();
        let length = file.metadata().unwrap().len();
        let mut body = multipart_related_file("test", b"{}", file, length, "text/csv")
            .unwrap()
            .body;
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(0)
            .unwrap();

        runtime.block_on(async {
            let prefix = std::future::poll_fn(|cx| std::pin::Pin::new(&mut body).poll_frame(cx))
                .await
                .unwrap()
                .unwrap()
                .into_data()
                .unwrap();
            assert!(prefix.starts_with(b"--test\r\n"));
            let failure = std::future::poll_fn(|cx| std::pin::Pin::new(&mut body).poll_frame(cx))
                .await
                .unwrap()
                .unwrap_err();
            let failure = crate::error::request_error("upload CSV", &failure);
            assert_eq!(failure.status, Status::IO);
            assert!(failure.message.contains("file may have been truncated"));
            assert!(body.is_end_stream());
            assert!(
                std::future::poll_fn(|cx| std::pin::Pin::new(&mut body).poll_frame(cx))
                    .await
                    .is_none()
            );
        });
        std::fs::remove_file(path).unwrap();
    }
}
