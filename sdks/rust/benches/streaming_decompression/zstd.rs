//! Level-3 Zstd benchmark fixture using the SDK's wire tag and decoders.
pub use spacetimedb_client_api_messages::websocket::common::SERVER_MSG_COMPRESSION_TAG_ZSTD;
pub use spacetimedb_sdk::unstable::streaming_decompression::{buffered, streaming};
use std::io::Write;

pub fn compress(bytes: &[u8]) -> Vec<u8> {
    let mut out = vec![SERVER_MSG_COMPRESSION_TAG_ZSTD];
    // Explicit level 3, checksum enabled so post-decode validation is tested.
    let mut encoder = zstd::stream::write::Encoder::new(&mut out, 3).unwrap();
    encoder.include_checksum(true).unwrap();
    encoder.write_all(bytes).unwrap();
    encoder.finish().unwrap();
    out
}
