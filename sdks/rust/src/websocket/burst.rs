//! Bounded, ordered decoding for short frames already available on a native socket.

use super::{NativeStream, WebSocketError, WebSocketMessage, WebSocketStream, WsError};
use crate::compression::{ConnectionDecoder, Incoming};
use bytes::Bytes;
use futures::{FutureExt, TryStreamExt};
use futures_channel::mpsc::UnboundedSender;
use spacetimedb_client_api_messages::websocket::common::SERVER_MSG_COMPRESSION_TAG_NONE;
use std::collections::VecDeque;
use tokio::sync::Semaphore;
use tokio::task::{self, JoinHandle};

const FRAMES: usize = 192;
const BATCHES: usize = 8;
const MAX_BYTES: usize = 4096;
const MIN_PARALLEL_FRAMES: usize = 32;

// Connections share Tokio's blocking pool. Don't grow it by up to eight
// threads per socket when several regions catch up at the same time.
static DECODERS: Semaphore = Semaphore::const_new(4);

type SocketItem = Result<Option<WebSocketMessage>, WebSocketError>;

pub(super) struct Burst<T> {
    // Lookahead may include a control frame, error or EOF. Let the usual
    // message loop handle it before polling the socket again.
    pub(super) queued: Option<SocketItem>,
    batches: VecDeque<Batch<T>>,
    parse: fn(&[u8]) -> Option<T>,
}

enum Batch<T> {
    Parallel(JoinHandle<Vec<Frame<T>>>),
    Inline(Vec<Bytes>),
}

enum Frame<T> {
    Ready(Result<Incoming<T>, WsError>),
    Serial(Bytes),
}

// A bounded burst may exceed Tokio's cooperative read budget. Never wait for
// another frame just to fill a batch.
fn poll_frame(sock: &mut WebSocketStream<NativeStream>) -> Option<SocketItem> {
    task::unconstrained(sock.try_next()).now_or_never()
}

impl<T: Send + 'static> Burst<T> {
    pub(super) fn new(parse: fn(&[u8]) -> Option<T>) -> Self {
        Self {
            queued: None,
            batches: VecDeque::new(),
            parse,
        }
    }

    pub(super) async fn before_select(
        &mut self,
        sock: &mut WebSocketStream<NativeStream>,
        tx: &UnboundedSender<Incoming<T>>,
        decoder: &mut ConnectionDecoder,
    ) {
        if let Some(Batch::Inline(frames)) = self.batches.back() {
            let saturated = frames.len() >= MIN_PARALLEL_FRAMES;
            self.drain(tx, decoder).await;
            if saturated {
                // poll_frame bypasses Tokio's budget. Give the parser and
                // callback tasks a chance to drain before another full batch.
                task::yield_now().await;
            }
        } else if self.batches.len() == BATCHES {
            self.deliver_oldest(tx, decoder).await;
        }
        if self.queued.is_none() && !self.batches.is_empty() {
            self.queued = poll_frame(sock);
            if self.queued.is_none() {
                // No more input ready. Deliver even if the peer goes quiet.
                self.drain(tx, decoder).await;
            }
        }
    }

    /// Return the original frame for serial decoding if there is no batch.
    pub(super) fn try_batch(
        &mut self,
        first: Bytes,
        sock: &mut WebSocketStream<NativeStream>,
        record_metrics: &impl Fn(usize),
    ) -> Option<Bytes> {
        if first.len() > MAX_BYTES {
            return Some(first);
        }
        let mut next_short = || match poll_frame(sock) {
            Some(Ok(Some(message))) if message.is_binary() && message.as_payload().len() <= MAX_BYTES => {
                record_metrics(message.as_payload().len());
                Some(message.into_payload().into())
            }
            other => {
                self.queued = other;
                None
            }
        };
        let Some(second) = next_short() else {
            return Some(first);
        };
        let mut frames = Vec::with_capacity(MIN_PARALLEL_FRAMES);
        frames.push(first);
        frames.push(second);
        frames.extend(std::iter::from_fn(next_short).take(FRAMES - 2));
        self.batches.push_back(Batch::start(frames, self.parse, &DECODERS));
        None
    }

    pub(super) async fn drain(&mut self, tx: &UnboundedSender<Incoming<T>>, decoder: &mut ConnectionDecoder) {
        while !self.batches.is_empty() {
            self.deliver_oldest(tx, decoder).await;
        }
    }

    async fn deliver_oldest(&mut self, tx: &UnboundedSender<Incoming<T>>, decoder: &mut ConnectionDecoder) {
        let mut deliver = |frame| {
            let result = match frame {
                Frame::Ready(result) => result,
                Frame::Serial(bytes) => decoder.decode_with(&bytes, self.parse),
            };
            match result {
                Ok(msg) => tx.unbounded_send(msg).map_err(|_| ()),
                Err(err) => {
                    log::warn!("Failed to decode binary frame: {err}");
                    Ok(())
                }
            }
        };
        // Stop sending if the connection's receiver was dropped.
        let _ = match self.batches.pop_front().unwrap() {
            Batch::Parallel(task) => task
                .await
                .expect("frame decoder panicked")
                .into_iter()
                .try_for_each(deliver),
            Batch::Inline(frames) => frames.into_iter().try_for_each(|bytes| deliver(Frame::Serial(bytes))),
        };
    }
}

impl<T: Send + 'static> Batch<T> {
    fn start(frames: Vec<Bytes>, parse: fn(&[u8]) -> Option<T>, slots: &'static Semaphore) -> Self {
        if frames.len() >= MIN_PARALLEL_FRAMES
            && let Ok(permit) = slots.try_acquire()
        {
            Self::Parallel(task::spawn_blocking(move || {
                let _permit = permit;
                frames.into_iter().map(|bytes| decode(bytes, parse)).collect()
            }))
        } else {
            // Deliver after older batches, without waiting for a worker slot.
            Self::Inline(frames)
        }
    }
}

fn decode<T>(bytes: Bytes, parse: fn(&[u8]) -> Option<T>) -> Frame<T> {
    if bytes.first() == Some(&SERVER_MSG_COMPRESSION_TAG_NONE) {
        return Frame::Ready(Incoming::from_plain(&bytes[1..], parse));
    }
    #[cfg(all(feature = "native-small-gzip", not(target_arch = "wasm32")))]
    {
        thread_local! {
            static GZIP: std::cell::RefCell<crate::native_small_gzip::SmallGzip> = Default::default();
        }
        if let Some(result) = GZIP.with_borrow_mut(|gzip| gzip.try_decode_with(&bytes, parse)) {
            return Frame::Ready(result);
        }
    }
    // Short compressed frames can expand into snapshots. Keep general
    // decompression serial, reusing the connection's bounded scratch space.
    Frame::Serial(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;

    #[tokio::test]
    async fn small_and_saturated_batches_stay_inline_in_wire_order() {
        static SLOTS: Semaphore = Semaphore::const_new(1);
        fn parse(bytes: &[u8]) -> Option<u8> {
            bytes.get(1).copied()
        }
        let batch = |id, n| {
            Batch::start(
                vec![Bytes::from(vec![SERVER_MSG_COMPRESSION_TAG_NONE, 4, id]); n],
                parse,
                &SLOTS,
            )
        };
        let mut burst = Burst::new(parse);
        let small = batch(1, MIN_PARALLEL_FRAMES - 1);
        assert!(matches!(small, Batch::Inline(_)));
        burst.batches.push_back(small);
        let parallel = batch(2, MIN_PARALLEL_FRAMES);
        assert!(matches!(parallel, Batch::Parallel(_)));
        burst.batches.push_back(parallel);
        let permit = SLOTS.acquire().await.unwrap();
        let saturated = batch(3, FRAMES);
        assert!(matches!(saturated, Batch::Inline(_)));
        burst.batches.push_back(saturated);
        let (tx, mut rx) = futures_channel::mpsc::unbounded();
        burst.drain(&tx, &mut ConnectionDecoder::default()).await;
        drop(permit);
        drop(tx);
        for (id, count) in [(1, MIN_PARALLEL_FRAMES - 1), (2, MIN_PARALLEL_FRAMES), (3, FRAMES)] {
            for _ in 0..count {
                assert!(matches!(rx.next().await, Some(Incoming::Transaction(n)) if n == id));
            }
        }
        assert!(rx.next().await.is_none());
    }
}
