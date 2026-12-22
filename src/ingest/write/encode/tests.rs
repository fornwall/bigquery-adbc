use std::sync::Arc;

use adbc_core::error::Status;
use arrow_array::StringArray;
use arrow_array::cast::AsArray as _;
use arrow_buffer::Buffer;

use super::*;
use crate::arrow_ipc_bigquery::reader::decode_record_batch_message;

fn encoder_and_batch(values: Vec<String>, max_chunk_bytes: usize) -> (ChunkEncoder, RecordBatch) {
    let batch = RecordBatch::try_from_iter([("value", Arc::new(StringArray::from(values)) as _)]).unwrap();
    let mut encoder = ChunkEncoder::new(batch.schema()).unwrap();
    encoder.max_chunk_bytes = max_chunk_bytes;
    (encoder, batch)
}

/// The limit is small enough for the metadata of a message to matter, which only its plan knows, and
/// the size of the rows jumps, so that the last chunk suggests far too many of them.
#[test]
fn chunks_have_every_row_once_and_fit_a_request() {
    const LIMIT: usize = 4_000;
    let values: Vec<_> = (0..2_000)
        .map(|row| format!("{row}{}", "x".repeat(if row < 1_000 { 0 } else { row % 300 })))
        .collect();
    let (mut encoder, batch) = encoder_and_batch(values.clone(), LIMIT);
    let (mut decoded, mut sizes) = (Vec::new(), Vec::new());
    while decoded.len() < batch.num_rows() {
        let offset = decoded.len();
        let (chunk, rows) = encoder.encode(&batch, offset, offset, CHUNK_TARGET_BYTES).unwrap();
        sizes.push(chunk.len());
        let chunk = decode_record_batch_message(&Buffer::from(chunk), batch.schema()).unwrap();
        assert_eq!(chunk.num_rows(), rows);
        decoded.extend(
            chunk
                .column(0)
                .as_string::<i32>()
                .iter()
                .map(|value| value.unwrap().to_owned()),
        );
    }
    assert_eq!(decoded, values);
    assert!(sizes.iter().all(|&size| size <= LIMIT), "{sizes:?}");
    assert!(sizes.iter().sum::<usize>() > sizes.len() * LIMIT / 2, "{sizes:?}");
}

#[test]
fn a_row_may_exceed_the_target_but_not_the_request() {
    let (mut encoder, batch) = encoder_and_batch(vec!["x".repeat(4_096)], usize::MAX);
    let (chunk, _) = encoder.encode(&batch, 0, 7, 1).unwrap();
    encoder.max_chunk_bytes = chunk.len();
    assert_eq!(encoder.encode(&batch, 0, 7, 1).unwrap(), (chunk.clone(), 1));

    encoder.max_chunk_bytes = chunk.len() - 1;
    let refused = encoder.encode(&batch, 0, 7, 1).unwrap_err();
    assert_eq!(refused.status, Status::InvalidArguments);
    assert_eq!(
        refused.message,
        format!(
            "BigQuery ingest input row 7 serializes to {} bytes, more than the {} bytes of row data an AppendRows \
             request can carry; shorten its STRING or BYTES values, or split them across rows",
            chunk.len(),
            chunk.len() - 1
        )
    );
}
