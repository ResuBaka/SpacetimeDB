//! Reframe a trusted, private Region 14 STDBCAP1 fixture outside the timed run.
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::os::unix::fs::OpenOptionsExt;

fn main() -> io::Result<()> {
    let mut args = std::env::args_os().skip(1);
    let mut input = BufReader::new(File::open(args.next().expect("input.capture"))?);
    let dest = args.next().expect("output.wire");
    let brotli = match args.next().as_deref().and_then(|s| s.to_str()) {
        None | Some("zstd") => false,
        Some("brotli") => true,
        _ => return Err(io::ErrorKind::InvalidInput.into()),
    };
    let mut magic = [0; 8];
    input.read_exact(&mut magic)?;
    assert_eq!(&magic, b"STDBCAP1");
    let mut output = BufWriter::new(OpenOptions::new().create_new(true).write(true).mode(0o600).open(dest)?);
    let mut bytes = 0;
    while !input.fill_buf()?.is_empty() {
        let mut header = [0; 25];
        input.read_exact(&mut header)?;
        let len = u64::from_le_bytes(header[16..24].try_into().unwrap());
        let mut plain = Vec::new();
        if input.by_ref().take(len).read_to_end(&mut plain)? as u64 != len || plain.is_empty() {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        // Keep the exact set of compressed frames in the capture. Match the
        // server's compression levels and checksum settings, including the wire tag.
        let wire = match header[24] {
            0 => [b"\0".as_slice(), &plain].concat(),
            2 if brotli => {
                let mut wire = vec![1];
                let params = brotli::enc::BrotliEncoderParams {
                    quality: 1,
                    ..Default::default()
                };
                brotli::BrotliCompress(&mut plain.as_slice(), &mut wire, &params)?;
                wire
            }
            2 => {
                let mut encoder = zstd::stream::write::Encoder::new(vec![3], -2)?;
                encoder.include_checksum(true)?;
                encoder.write_all(&plain)?;
                encoder.finish()?
            }
            _ => return Err(io::ErrorKind::InvalidData.into()),
        };
        output.write_all(&plain[..1])?;
        output.write_all(&(wire.len() as u64).to_le_bytes())?;
        output.write_all(&wire)?;
        bytes += wire.len();
    }
    output.flush()?;
    println!("{bytes} tagged wire bytes");
    Ok(())
}
