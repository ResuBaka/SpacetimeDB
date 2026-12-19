//! Bounded, ordered decoding for short frames already available on a native socket.

use super::{NativeStream, WebSocketError, WebSocketMessage, WebSocketStream, WsConnection, WsError};
use crate::compression::ConnectionDecoder;
use bytes::Bytes;
use futures::{FutureExt, TryStreamExt};
use futures_channel::mpsc::UnboundedSender;
use spacetimedb_client_api_messages::websocket::{common::SERVER_MSG_COMPRESSION_TAG_NONE, v2::ServerMessage};
use std::collections::VecDeque;
use tokio::task::{self, JoinHandle};

const FRAMES: usize = 192;
const BATCHES: usize = 8;
const MAX_BYTES: usize = 4096;

type Incoming = Result<Option<WebSocketMessage>, WebSocketError>;

#[derive(Default)]
pub(super) struct Burst {
    // Lookahead may include a control frame, error or EOF. Let the usual
    // message loop handle it before polling the socket again.
    pub(super) queued: Option<Incoming>,
    batches: VecDeque<JoinHandle<Vec<Frame>>>,
}

enum Frame {
    Ready(Result<ServerMessage, WsError>),
    Serial(Bytes),
}

// A bounded burst may exceed Tokio's cooperative read budget. Never wait for
// another frame just to fill a batch.
fn poll_frame(sock: &mut WebSocketStream<NativeStream>) -> Option<Incoming> {
    task::unconstrained(sock.try_next()).now_or_never()
}

impl Burst {
    pub(super) async fn before_select(
        &mut self,
        sock: &mut WebSocketStream<NativeStream>,
        tx: &UnboundedSender<ServerMessage>,
        decoder: &mut ConnectionDecoder,
    ) {
        if self.batches.len() == BATCHES {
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
        let mut frames = Vec::with_capacity(FRAMES);
        frames.push(first);
        frames.push(second);
        frames.extend(std::iter::from_fn(next_short).take(FRAMES - 2));
        self.batches
            .push_back(task::spawn_blocking(move || frames.into_iter().map(decode).collect()));
        None
    }

    pub(super) async fn drain(&mut self, tx: &UnboundedSender<ServerMessage>, decoder: &mut ConnectionDecoder) {
        while !self.batches.is_empty() {
            self.deliver_oldest(tx, decoder).await;
        }
    }

    async fn deliver_oldest(&mut self, tx: &UnboundedSender<ServerMessage>, decoder: &mut ConnectionDecoder) {
        let batch = self.batches.pop_front().unwrap();
        for frame in batch.await.expect("frame decoder panicked") {
            let result = match frame {
                Frame::Ready(result) => result,
                Frame::Serial(bytes) => decoder.decode(&bytes),
            };
            match result {
                Ok(msg) => {
                    if tx.unbounded_send(msg).is_err() {
                        return;
                    }
                }
                Err(err) => log::warn!("Failed to decode binary frame: {err}"),
            }
        }
    }
}

fn decode(bytes: Bytes) -> Frame {
    if bytes.first() == Some(&SERVER_MSG_COMPRESSION_TAG_NONE) {
        return Frame::Ready(WsConnection::parse_response(&bytes));
    }
    #[cfg(all(feature = "native-small-gzip", not(target_arch = "wasm32")))]
    {
        thread_local! {
            static GZIP: std::cell::RefCell<crate::native_small_gzip::SmallGzip> = Default::default();
        }
        if let Some(result) = GZIP.with_borrow_mut(|gzip| gzip.try_decode(&bytes)) {
            return Frame::Ready(result);
        }
    }
    // Short compressed frames can expand into snapshots. Keep general
    // decompression serial, reusing the connection's bounded scratch space.
    Frame::Serial(bytes)
}
