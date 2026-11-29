//! Encode snapshot metadata with the normal BSATN encoder, keeping large
//! packed row buffers as separate segments of the same websocket message.
use super::{fragment, Data, Fragments, LARGE_FRAME_SIZE};
use bytes::{Bytes, BytesMut};
use spacetimedb::client::consume_each_list::ConsumeEachBuffer;
use spacetimedb::subscription::row_list_builder_pool::BsatnRowListBuilderPool;
use spacetimedb_client_api_messages::websocket::{common::SERVER_MSG_COMPRESSION_TAG_NONE, v2};
use spacetimedb_lib::{bsatn, buffer::BufWriter};

pub(super) fn encode(message: v2::ServerMessage, pool: &BsatnRowListBuilderPool, encoded_len: usize) -> Fragments {
    let mut writer = SnapshotWriter {
        metadata: BytesMut::new(),
        parts: Vec::new(),
        pool,
    };
    writer.put_u8(SERVER_MSG_COMPRESSION_TAG_NONE);
    bsatn::to_writer(&mut writer, &message).expect("preflight measured a valid BSATN snapshot");
    message.consume_each_list(&mut |buf| pool.try_put(buf));
    writer.finish_metadata();

    let mut parts = writer.parts.into_iter();
    let mut frames = fragment(parts.next().unwrap(), Data::Binary, LARGE_FRAME_SIZE);
    frames.following = parts;
    frames.remaining = encoded_len;
    frames
}

struct SnapshotWriter<'a> {
    metadata: BytesMut,
    parts: Vec<Bytes>,
    pool: &'a BsatnRowListBuilderPool,
}

impl SnapshotWriter<'_> {
    fn finish_metadata(&mut self) {
        if !self.metadata.is_empty() {
            self.parts.push(std::mem::take(&mut self.metadata).freeze());
        }
    }
}

impl BufWriter for SnapshotWriter<'_> {
    fn put_slice(&mut self, data: &[u8]) {
        self.metadata.extend_from_slice(data);
    }

    fn put_len_prefixed_bytes(&mut self, len: u32, data: &Bytes) {
        self.put_u32(len);
        if data.len() < LARGE_FRAME_SIZE {
            self.put_slice(data);
        } else {
            self.finish_metadata();
            self.parts.push(Bytes::from_owner(RowBuffer {
                data: data.clone(),
                pool: self.pool.clone(),
            }));
        }
    }
}

// Frames can outlive both the encoder and its connection. Recycle the original
// allocation only after the last frame/slice releases it, including on disconnect.
struct RowBuffer {
    data: Bytes,
    pool: BsatnRowListBuilderPool,
}

impl AsRef<[u8]> for RowBuffer {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl Drop for RowBuffer {
    fn drop(&mut self) {
        self.pool.try_put(std::mem::take(&mut self.data));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use spacetimedb_client_api_messages::websocket::common::RowSizeHint;

    fn snapshot(tables: Vec<v2::SingleTableRows>) -> v2::ServerMessage {
        v2::ServerMessage::SubscribeApplied(v2::SubscribeApplied {
            request_id: 37,
            query_set_id: v2::QuerySetId::new(14),
            rows: v2::QueryRows { tables: tables.into() },
        })
    }

    fn table(name: &'static str, hint: RowSizeHint, bytes: Bytes) -> v2::SingleTableRows {
        v2::SingleTableRows {
            table: name.into(),
            rows: v2::BsatnRowList::new(hint, bytes),
        }
    }

    #[test]
    fn packed_snapshot_has_identical_frame_boundaries_flags_and_bytes() {
        let pool = BsatnRowListBuilderPool::new();
        for extra in [0, 1, LARGE_FRAME_SIZE - 1] {
            let data: Bytes = (0..3 * LARGE_FRAME_SIZE + extra).map(|n| n as u8).collect();
            let message = snapshot(vec![
                table("empty", RowSizeHint::default(), Bytes::new()),
                table("fixed", RowSizeHint::FixedSize(1), data.clone()),
                table("variable", RowSizeHint::RowOffsets([0, 17].into()), data),
                table("small", RowSizeHint::FixedSize(3), Bytes::from_static(b"end")),
            ]);
            let mut expected = vec![SERVER_MSG_COMPRESSION_TAG_NONE];
            bsatn::to_writer(&mut expected, &message).unwrap();
            let mut frames = encode(message, &pool, expected.len());
            for reference in fragment(expected.into(), Data::Binary, LARGE_FRAME_SIZE) {
                let actual = frames.next().unwrap();
                assert_eq!(actual.header(), reference.header());
                assert_eq!(actual.payload(), reference.payload());
            }
            assert!(frames.next().is_none());
        }
    }

    #[test]
    fn interior_frame_borrows_original_rows_and_disconnect_recycles_them() {
        let pool = BsatnRowListBuilderPool::new();
        let rows = Bytes::from(vec![17; LARGE_FRAME_SIZE * 4]);
        let start = rows.as_ptr() as usize;
        let end = start + rows.len();
        let message = snapshot(vec![table("fixed", RowSizeHint::FixedSize(1), rows)]);
        let len = 1 + bsatn::to_len(&message).unwrap();
        let mut frames = encode(message, &pool, len);
        drop(frames.next().unwrap()); // Mixed metadata and initial rows.
        let in_flight = frames.next().unwrap();
        let pointer = in_flight.payload().as_ptr() as usize;
        assert!((start..end).contains(&pointer));
        assert!(pointer + in_flight.payload().len() <= end);
        drop(frames); // The connection closed while still holding an interior frame.
        assert_eq!(pool.returned_count(), 0);
        drop(in_flight);
        assert_eq!(pool.returned_count(), 1);
    }
}
