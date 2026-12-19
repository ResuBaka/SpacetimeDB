//! Compare a connection's decoder to the stateless streaming reference.
//! Run on trusted Region 14 wire fixtures only. Never log message contents.
use bytes::Bytes;
use spacetimedb_sdk::{
    __codegen::__sats::bsatn,
    unstable::streaming_decompression::{streaming, ReplayDecoder},
};

fn main() -> std::io::Result<()> {
    let mut decoder = ReplayDecoder::default();
    let mut count = 0;
    for path in std::env::args_os().skip(1) {
        let input = Bytes::from(std::fs::read(path)?);
        let mut src = input.as_ref();
        while !src.is_empty() {
            let len = usize::try_from(u64::from_le_bytes(src[1..9].try_into().unwrap())).unwrap();
            let tag = src[0];
            let (frame, tail) = src[9..].split_at(len);
            src = tail;
            if tag != 4 || frame[0] == 0 {
                continue;
            }
            let mut check = |wire: &Bytes| {
                let actual = decoder.decode(wire).map(|m| bsatn::to_vec(&m).unwrap());
                let expected = streaming(wire).map(|m| bsatn::to_vec(&m).unwrap());
                assert!(actual == expected, "mismatch at comparison {count}");
                count += 1;
            };
            let bytes = input.slice_ref(frame);
            check(&bytes);
            for end in [1, 3, 5, 6, len / 2, len - 2, len - 1] {
                check(&bytes.slice(..end));
            }
            if matches!(frame[0], 2 | 3) {
                for index in [1, 4, 5, 6, len / 2, len - 4, len - 1] {
                    let mut changed = frame.to_vec();
                    changed[index] ^= 1;
                    check(&changed.into());
                }
            }
            let mut extra = frame.to_vec();
            extra.push(0);
            check(&extra.into());
            check(&bytes);
        }
    }
    println!("{count} comparisons matched");
    Ok(())
}
