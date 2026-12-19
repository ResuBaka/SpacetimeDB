//! Speculative v2 transaction decoder for generated cacheless bindings.
//! Borrow names and row spans from the current payload, then queue only the
//! typed update. Never keep a slice of a socket allocation in a cache or queue.
use spacetimedb_client_api_messages::websocket::common::QuerySetId;
use spacetimedb_sats::bsatn::from_reader;
use std::slice::ChunksExact;

pub struct Rows<'a> {
    pub(crate) inserts: ChunksExact<'a, u8>,
    pub(crate) deletes: ChunksExact<'a, u8>,
}

// BsatnRowList: a RowSizeHint followed by the length-prefixed row bytes.
// Keep variable-width data on the general parser, except for empty lists.
fn list<'a>(input: &mut &'a [u8]) -> Option<ChunksExact<'a, u8>> {
    match from_reader::<u8>(input).ok()? {
        0 => {
            let width = usize::from(from_reader::<u16>(input).ok()?);
            let data = from_reader::<&[u8]>(input).ok()?;
            if width == 0 || !data.len().is_multiple_of(width) {
                return None;
            }
            Some(data.chunks_exact(width))
        }
        1 if from_reader::<u32>(input).ok()? == 0 && from_reader::<u32>(input).ok()? == 0 => Some([].chunks_exact(1)),
        _ => None,
    }
}

/// Parse one row group per table. Unsupported shapes, unknown names and
/// errors discard the whole tentative update and use normal BSATN decoding.
pub fn try_parse_transaction<T>(
    bytes: &[u8],
    create: impl FnOnce(usize) -> T,
    mut append: impl FnMut(&mut T, &str, Rows<'_>) -> Option<()>,
) -> Option<T> {
    let mut input = bytes.strip_prefix(&[4])?;
    let sets = from_reader::<u32>(&mut input).ok()?;
    // The usual transaction touches one table per set. Bound the speculative
    // capacity independently of the untrusted counts and the schema size.
    let mut update = create(sets.min(8) as usize);
    for _ in 0..sets {
        from_reader::<QuerySetId>(&mut input).ok()?;
        let tables = from_reader::<u32>(&mut input).ok()?;
        for _ in 0..tables {
            let name = from_reader::<&str>(&mut input).ok()?;
            if from_reader::<u32>(&mut input).ok()? != 1 {
                return None;
            }
            let kind = from_reader::<u8>(&mut input).ok()?;
            let inserts = list(&mut input)?;
            let deletes = match kind {
                0 => list(&mut input)?,
                1 => [].chunks_exact(1),
                _ => return None,
            };
            append(&mut update, name, Rows { inserts, deletes })?;
        }
    }
    // Let the general decoder decide how to handle trailing data.
    input.is_empty().then_some(update)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compression::{ConnectionDecoder, Incoming};
    use crate::spacetime_module::TableUpdate;
    use bytes::Bytes;
    use spacetimedb_client_api_messages::websocket::{common::*, v2};
    use spacetimedb_sats::bsatn;

    fn frame(hint: RowSizeHint) -> Bytes {
        let rows = |values: &[u32]| {
            let data: Vec<_> = values.iter().flat_map(|value| value.to_le_bytes()).collect();
            BsatnRowList::new(hint.clone(), data.into())
        };
        let msg = v2::ServerMessage::TransactionUpdate(v2::TransactionUpdate {
            query_sets: [v2::QuerySetUpdate {
                query_set_id: QuerySetId::new(1),
                tables: [v2::TableUpdate {
                    table_name: "test".into(),
                    rows: [v2::TableUpdateRows::PersistentTable(v2::PersistentTableRows {
                        inserts: rows(&[3, 4]),
                        deletes: rows(&[1, 2]),
                    })]
                    .into(),
                }]
                .into(),
            }]
            .into(),
        });
        let mut wire = vec![SERVER_MSG_COMPRESSION_TAG_NONE];
        bsatn::to_writer(&mut wire, &msg).unwrap();
        wire.into()
    }

    fn parse(plain: &[u8]) -> Option<TableUpdate<u32>> {
        try_parse_transaction(
            plain,
            |_| TableUpdate::default(),
            |update, name, rows| {
                assert_eq!(name, "test");
                let range = plain.as_ptr_range();
                assert!(range.contains(&name.as_ptr()));
                for row in rows.inserts.clone().chain(rows.deletes.clone()) {
                    assert!(range.contains(&row.as_ptr()));
                }
                update.append(TableUpdate::parse_borrowed(rows)?);
                Some(())
            },
        )
    }

    #[test]
    fn transaction_borrows_the_payload_without_pinning_it_in_the_queue() {
        let mut decoder = ConnectionDecoder::default();
        let wire = frame(RowSizeHint::FixedSize(4));
        let Incoming::Transaction(update) = decoder.decode_with(&wire, parse).unwrap() else {
            panic!("expected direct decode");
        };
        assert!(wire.is_unique());
        drop(wire);
        assert_eq!(update.deletes().iter().map(|r| r.row).collect::<Vec<_>>(), [1, 2]);
        assert_eq!(update.inserts().iter().map(|r| r.row).collect::<Vec<_>>(), [3, 4]);
    }

    #[test]
    fn unsupported_layouts_and_errors_stay_on_the_regular_path() {
        let mut decoder = ConnectionDecoder::default();
        let variable = frame(RowSizeHint::RowOffsets([0, 4].into()));
        assert!(matches!(
            decoder.decode_with(&variable, parse),
            Ok(Incoming::Message(v2::ServerMessage::TransactionUpdate(_)))
        ));
        for width in [0, 3] {
            assert!(parse(&frame(RowSizeHint::FixedSize(width))[1..]).is_none());
        }
        let wire = frame(RowSizeHint::FixedSize(4));
        let padded = Bytes::from([&wire[..], &[0]].concat());
        assert!(matches!(
            decoder.decode_with(&padded, parse),
            Ok(Incoming::Message(v2::ServerMessage::TransactionUpdate(_)))
        ));
        // The encoded table name is followed by the group count, group
        // variant and insert size hint. Invalid tags must use BSATN errors.
        let group = wire.windows(4).position(|w| w == b"test").unwrap() + 8;
        for index in [group, group + 1] {
            let mut malformed = wire.to_vec();
            malformed[index] = 255;
            let input = Bytes::from(malformed);
            assert!(parse(&input[1..]).is_none());
            assert!(decoder.decode_with(&input, parse).is_err());
        }
        for end in 0..wire.len() {
            let input = wire.slice(..end);
            let expected = decoder.decode(&input).unwrap_err();
            let Err(actual) = decoder.decode_with(&input, parse) else {
                panic!("accepted truncation at byte {end}");
            };
            assert_eq!(expected.to_string(), actual.to_string());
        }
    }
}
