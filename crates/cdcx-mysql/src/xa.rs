//! The XA prepare event, which `mysql_common` hands over as its raw body.

/// What an XA prepare event says: whether the transaction committed in one phase, and its XID.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct XaPrepare {
    /// `XA COMMIT ... ONE PHASE`: the transaction committed with this event. Otherwise it is only prepared, and a
    /// later `XA COMMIT` or `XA ROLLBACK` decides it.
    pub(crate) one_phase: bool,
    /// the XID as `XA COMMIT` takes it: `X'<gtrid>',X'<bqual>',<format id>`
    pub(crate) xid: String,
}

/// Reads an XA prepare event's body, as MySQL writes it: a one-phase flag byte, then the XID's format id, its gtrid
/// length and its bqual length as 4-byte little-endian integers, then the gtrid and bqual bytes.
pub(crate) fn read_xa_prepare(body: &[u8]) -> Result<XaPrepare, String> {
    let malformed = || format!("malformed XA prepare event of {} bytes", body.len());
    let (&flag, rest) = body.split_first().ok_or_else(malformed)?;
    let word = |at: usize| -> Result<u32, String> {
        rest.get(at..at + 4)
            .and_then(|bytes| bytes.try_into().ok())
            .map(u32::from_le_bytes)
            .ok_or_else(malformed)
    };
    // MySQL writes the format id as a signed integer
    let format_id = word(0)?.cast_signed();
    let gtrid_length = usize::try_from(word(4)?).map_err(|_| malformed())?;
    let bqual_length = usize::try_from(word(8)?).map_err(|_| malformed())?;
    let data = rest.get(12..).ok_or_else(malformed)?;
    if Some(data.len()) != gtrid_length.checked_add(bqual_length) {
        return Err(malformed());
    }
    let (gtrid, bqual) = data.split_at(gtrid_length);
    Ok(XaPrepare {
        one_phase: flag != 0,
        xid: format!("X'{}',X'{}',{format_id}", hex(gtrid), hex(bqual)),
    })
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_one_phase_flag_and_the_xid_as_xa_commit_takes_it() {
        let two_phase = [0, 1, 0, 0, 0, 3, 0, 0, 0, 1, 0, 0, 0, b'o', b'n', b'e', b'b'];
        let one_phase = [1, 1, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, b'b', b'i', b'g'];

        assert_eq!(
            read_xa_prepare(&two_phase),
            Ok(XaPrepare {
                one_phase: false,
                xid: "X'6f6e65',X'62',1".to_owned()
            })
        );
        assert_eq!(
            read_xa_prepare(&one_phase),
            Ok(XaPrepare {
                one_phase: true,
                xid: "X'626967',X'',1".to_owned()
            })
        );
    }

    #[test]
    fn fails_on_a_body_shorter_or_longer_than_its_lengths() {
        let full = [0, 1, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, b'o', b'n', b'e'];

        for body in [&full[..0], &full[..9], &full[..15], &[&full[..], b"x"].concat()[..]] {
            assert!(read_xa_prepare(body).is_err(), "{body:?}");
        }
    }
}
