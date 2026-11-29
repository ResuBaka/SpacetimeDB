//! Stream one known-length initial row list without ever waiting for a socket
//! under a database read lock.
use super::metrics::{get_query_metrics, QueryMetrics};
use super::module_subscription_manager::{from_tx_offset, BroadcastQueue, Plan};
use crate::client::{messages::OutboundMessage, ClientConnectionSender, Protocol, WsVersion};
use bytes::{Bytes, BytesMut};
use itertools::Itertools;
use spacetimedb_client_api_messages::websocket::{common, v2};
use spacetimedb_datastore::locking_tx_datastore::TxId;
use spacetimedb_execution::pipelined::{PipelinedExecutor, PipelinedProject, PipelinedScan};
use spacetimedb_lib::{bsatn, metrics::ExecutionMetrics};
use spacetimedb_sats::raw_identifier::RawIdentifier;
use std::{sync::Arc, time::Instant};
use tokio::sync::{mpsc, oneshot, Semaphore, SemaphorePermit};

pub use zstd;

const MIB: usize = 1024 * 1024;
const CHUNK: usize = 256 * 1024; // Multiple of the large websocket frame size.
const QUEUE_CHUNKS: usize = 4;
// Reserve for the worst case before publishing anything. Other subscriptions
// can still use the ordinary packed response when streaming admission is full.
static IN_FLIGHT_MIB: Semaphore = Semaphore::const_new(512);

#[derive(Debug)]
pub struct ScanSnapshot {
    pub rows: usize,
    pub encoded_len: usize,
    pub zstd: bool,
    chunks: mpsc::Receiver<Bytes>,
    remainder: Option<oneshot::Receiver<Vec<Bytes>>>,
    tail: std::vec::IntoIter<Bytes>,
    _reservation: SemaphorePermit<'static>,
}

impl ScanSnapshot {
    /// A missing remainder means the producer stopped before completing this
    /// message. The socket task must terminate rather than send another message.
    pub async fn next_chunk(&mut self) -> Result<Option<Bytes>, oneshot::error::RecvError> {
        if let Some(remainder) = &mut self.remainder {
            if let Some(chunk) = self.chunks.recv().await {
                return Ok(Some(chunk));
            }
            self.tail = remainder.await?.into_iter();
            self.remainder = None;
        }
        Ok(self.tail.next())
    }
}

pub(super) fn try_stream(
    database: &spacetimedb_lib::Identity,
    tx: &TxId,
    queries: &[Arc<Plan>],
    request_id: u32,
    query_set_id: v2::QuerySetId,
    sender: &Arc<ClientConnectionSender>,
    queue: &BroadcastQueue,
) -> Option<(ExecutionMetrics, QueryMetrics)> {
    if !matches!(sender.config.version, WsVersion::V2 | WsVersion::V3)
        || !matches!(sender.config.protocol, Protocol::Binary)
        || !matches!(sender.config.compression, common::Compression::None | common::Compression::Zstd)
    {
        return None;
    }
    let [plan] = queries else { return None };
    let fragment = plan.plans_fragments().exactly_one().ok()?;
    let PipelinedProject::None(PipelinedExecutor::TableScan(PipelinedScan {
        table,
        limit: None,
        delta: None,
    })) = fragment.base_plan()
    else {
        return None;
    };
    if fragment.is_view() || plan.returns_event_table() || *table != plan.subscribed_table_id() {
        return None;
    }
    let table = tx.snapshot_table(*table)?;
    let (width, pages) = table.fixed_bsatn_pages()?;
    let rows = usize::try_from(table.num_rows()).ok()?;
    let data_len = rows.checked_mul(usize::from(width))?;
    if !(MIB..=256 * MIB).contains(&data_len) {
        return None;
    }

    let start = Instant::now();
    let mut pending = snapshot_header(
        request_id,
        query_set_id,
        plan.subscribed_table_name().clone(),
        width,
        data_len as u32,
    )?;
    let encoded_len = pending.len() + data_len;
    let reservation = IN_FLIGHT_MIB.try_acquire_many(encoded_len.div_ceil(MIB) as u32).ok()?;
    let (chunks, rx) = mpsc::channel(QUEUE_CHUNKS);
    let (finish, remainder) = oneshot::channel();
    let stream = ScanSnapshot {
        zstd: sender.config.compression == common::Compression::Zstd,
        rows,
        encoded_len,
        chunks: rx,
        remainder: Some(remainder),
        tail: Default::default(),
        _reservation: reservation,
    };
    // Same FIFO and visible offset as the ordinary initial update; confirmed
    // readers still go through the connection's durability barrier.
    let _ = queue.send_outbound(
        sender.clone(),
        Some(from_tx_offset(tx.visible_offset())),
        OutboundMessage::Snapshot(Box::new(stream)),
    );

    let mut output = ChunkOutput {
        chunks,
        tail: Vec::new(),
    };
    let mut scanned = 0;
    let mut crossing_page = Vec::new();
    for page in pages {
        if finish.is_closed() {
            break;
        }
        let page_len = page.encoded_len();
        scanned += page_len;
        let space = CHUNK - pending.len();
        if page_len < space {
            page.append_to(&mut pending);
        } else {
            // A table page is smaller than CHUNK. Copy only pages crossing a
            // chunk boundary, so queued Bytes own exact-sized allocations.
            crossing_page.clear();
            page.append_to(&mut crossing_page);
            let (first, rest) = crossing_page.split_at(space);
            pending.extend_from_slice(first);
            output.push(pending.split().freeze());
            pending.reserve(CHUNK.min(data_len - scanned + rest.len()));
            pending.extend_from_slice(rest);
        }
    }
    if !finish.is_closed() {
        assert_eq!(scanned, data_len, "snapshot row count changed during read transaction");
        if !pending.is_empty() {
            output.push(pending.freeze());
        }
        if !output.tail.is_empty() {
            crate::worker_metrics::WORKER_METRICS
                .subscription_snapshot_fallbacks
                .with_label_values(database)
                .inc();
        }
        let _ = finish.send(output.tail);
    }
    let metrics = ExecutionMetrics {
        rows_scanned: 2 * (scanned / usize::from(width)),
        bytes_scanned: scanned,
        bytes_sent_to_clients: scanned,
        ..Default::default()
    };
    let qm = get_query_metrics(
        plan.subscribed_table_name().clone(),
        fragment.scan_metrics(),
        metrics.rows_scanned as u64,
        start.elapsed().as_micros() as u64,
    );
    Some((metrics, qm))
}

fn snapshot_header(
    request_id: u32,
    query_set_id: v2::QuerySetId,
    table: spacetimedb_schema::table_name::TableName,
    width: u16,
    data_len: u32,
) -> Option<BytesMut> {
    let message = v2::ServerMessage::SubscribeApplied(v2::SubscribeApplied {
        request_id,
        query_set_id,
        rows: v2::QueryRows {
            tables: Box::new([v2::SingleTableRows {
                table: RawIdentifier::new(&*table),
                rows: v2::BsatnRowList::new(common::RowSizeHint::FixedSize(width), Bytes::new()),
            }]),
        },
    });
    let mut pending = BytesMut::with_capacity(CHUNK);
    pending.extend_from_slice(&[common::SERVER_MSG_COMPRESSION_TAG_NONE]);
    bsatn::to_writer(&mut pending, &message).ok()?;
    // The final field is the length-prefixed row blob. Only its length
    // changes from the canonical empty-list header.
    let prefix_len = pending.len();
    if prefix_len >= CHUNK {
        return None;
    }
    pending[prefix_len - 4..].copy_from_slice(&data_len.to_le_bytes());
    Some(pending)
}

struct ChunkOutput {
    chunks: mpsc::Sender<Bytes>,
    tail: Vec<Bytes>,
}

impl ChunkOutput {
    fn push(&mut self, chunk: Bytes) {
        if !self.tail.is_empty() {
            self.tail.push(chunk);
        } else if let Err(mpsc::error::TrySendError::Full(chunk)) = self.chunks.try_send(chunk) {
            // Switch exactly once. Do not retry, block, or rescan the table.
            self.tail.push(chunk);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn streamed_header_and_rows_match_canonical_subscribe_applied() {
        let table = spacetimedb_schema::table_name::TableName::for_test("map.locations");
        let query = v2::QuerySetId::new(9);
        let data = Bytes::from_static(b"abcd");
        let message = v2::ServerMessage::SubscribeApplied(v2::SubscribeApplied {
            request_id: 42,
            query_set_id: query,
            rows: v2::QueryRows {
                tables: Box::new([v2::SingleTableRows {
                    table: RawIdentifier::new(&*table),
                    rows: v2::BsatnRowList::new(common::RowSizeHint::FixedSize(2), data.clone()),
                }]),
            },
        });
        let mut expected = vec![common::SERVER_MSG_COMPRESSION_TAG_NONE];
        bsatn::to_writer(&mut expected, &message).unwrap();
        let mut actual = snapshot_header(42, query, table, 2, data.len() as u32).unwrap();
        actual.extend_from_slice(&data);
        assert_eq!(&actual[..], expected);
    }

    #[tokio::test]
    async fn queue_saturation_buffers_once_even_if_receiver_catches_up() {
        let (tx, chunks) = mpsc::channel(1);
        let (finish, remainder) = oneshot::channel();
        let mut output = ChunkOutput {
            chunks: tx,
            tail: vec![],
        };
        let mut input = ScanSnapshot {
            rows: 0,
            encoded_len: 3,
            zstd: false,
            chunks,
            remainder: Some(remainder),
            tail: Default::default(),
            _reservation: IN_FLIGHT_MIB.try_acquire().unwrap(),
        };
        output.push(Bytes::from_static(b"a"));
        output.push(Bytes::from_static(b"b"));
        assert_eq!(input.next_chunk().await.unwrap().unwrap(), &b"a"[..]);
        output.push(Bytes::from_static(b"c"));
        assert_eq!(output.tail.len(), 2);
        drop(output.chunks);
        finish.send(output.tail).unwrap();
        for expected in [b"b", b"c"] {
            assert_eq!(input.next_chunk().await.unwrap().unwrap(), &expected[..]);
        }
        assert!(input.next_chunk().await.unwrap().is_none());
    }
}
