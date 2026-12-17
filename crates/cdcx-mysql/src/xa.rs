//! The XA statements and the XA prepare event of the binlog; `mysql_common` hands the event over as its raw body.

use std::collections::HashMap;

use crate::position::{BinlogFile, Gtid};
use crate::{Error, Result};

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

/// An XA statement the binlog holds as a query.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum XaStatement {
    Start,
    Commit,
    Rollback,
}

/// The XA statement a query is, with its XID, which MySQL writes as `X'<gtrid>',X'<bqual>',<format id>` whatever
/// form the session used; `None` for another statement, `XA END` included.
pub(crate) fn read_xa_statement(sql: &str) -> Option<(XaStatement, String)> {
    let sql = sql.trim();
    [
        ("XA START ", XaStatement::Start),
        ("XA COMMIT ", XaStatement::Commit),
        ("XA ROLLBACK ", XaStatement::Rollback),
    ]
    .into_iter()
    .find_map(|(prefix, statement)| {
        let head = sql.get(..prefix.len())?;
        head.eq_ignore_ascii_case(prefix)
            .then(|| (statement, sql[prefix.len()..].trim().to_owned()))
    })
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Where a transaction begins, and its GTID when it has one.
pub(crate) type TransactionAt = (BinlogFile, Option<Gtid>);

/// What an XA step a pass over the binlog saw does to its transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum XaStep {
    /// a two-phase prepare: the transaction waits for its decision
    Prepare,
    Commit,
    Rollback,
}

/// A two-phase prepare, `XA COMMIT` or `XA ROLLBACK` a pass over the binlog saw, with where its transaction begins.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct XaEvent {
    pub(crate) xid: String,
    pub(crate) step: XaStep,
    pub(crate) at: TransactionAt,
}

/// The `XA COMMIT`s a read receives whose prepare it does not: the prepares found in what a GTID dump skipped, and
/// the commits whose prepare is before everything the pass saw.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Uncovered {
    pub(crate) prepares: Vec<(String, TransactionAt)>,
    /// each commit's XID, with where the commit begins
    pub(crate) lone: Vec<(String, BinlogFile)>,
}

/// Matches each `XA COMMIT` in `sent`, the steps the read receives, with the latest step of its XID before it,
/// among those and the steps in `skipped`, the regions a GTID dump skipped. A commit after a prepare the read
/// receives is covered; after a skipped prepare, that prepare is returned; after nothing, the commit is lone. A
/// commit after a decision of its XID, with no prepare between, fails: the stream lacks the prepare.
pub(crate) fn match_commits(sent: &[XaEvent], skipped: &[XaEvent]) -> Result<Uncovered> {
    let mut steps = Vec::with_capacity(sent.len() + skipped.len());
    for (received, events) in [(true, sent), (false, skipped)] {
        for event in events {
            steps.push((event.at.0.as_u64()?, received, event));
        }
    }
    // a stable sort keeps the order of steps at one position, as a commit and the next prepare never are
    steps.sort_by_key(|(at, ..)| *at);
    let mut uncovered = Uncovered::default();
    let mut latest: HashMap<&str, (bool, &XaEvent)> = HashMap::new();
    for (_, received, event) in steps {
        if received && event.step == XaStep::Commit {
            match latest.get(event.xid.as_str()) {
                Some((true, prepare)) if prepare.step == XaStep::Prepare => {}
                Some((false, prepare)) if prepare.step == XaStep::Prepare => {
                    uncovered.prepares.push((event.xid.clone(), prepare.at.clone()));
                }
                Some((_, decision)) => return Err(decided_before(event, decision)),
                None => uncovered.lone.push((event.xid.clone(), event.at.0.clone())),
            }
        }
        latest.insert(&event.xid, (received, event));
    }
    Ok(uncovered)
}

/// Takes from `wanted`, commits whose prepare is before a region of the binlog, those `events`, the region's
/// steps in binlog order, hold the prepare of: the latest step of the XID in the region. A decision there, with no
/// prepare after it, fails.
pub(crate) fn take_prepares(
    events: &[XaEvent],
    wanted: &mut Vec<(String, BinlogFile)>,
    found: &mut Vec<(String, TransactionAt)>,
) -> Result<()> {
    let latest: HashMap<&str, &XaEvent> = events.iter().map(|event| (event.xid.as_str(), event)).collect();
    let mut kept = Vec::with_capacity(wanted.len());
    for (xid, commit) in wanted.drain(..) {
        match latest.get(xid.as_str()) {
            Some(prepare) if prepare.step == XaStep::Prepare => found.push((xid, prepare.at.clone())),
            Some(decision) => {
                return Err(decided_before(
                    &XaEvent {
                        xid,
                        step: XaStep::Commit,
                        at: (commit, None),
                    },
                    decision,
                ));
            }
            None => kept.push((xid, commit)),
        }
    }
    *wanted = kept;
    Ok(())
}

fn decided_before(commit: &XaEvent, decision: &XaEvent) -> Error {
    Error::Protocol {
        position: commit.at.0.to_string(),
        message: format!(
            "XA COMMIT of transaction {} follows its decision at binlog position {}, with no prepare between",
            commit.xid, decision.at.0
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(xid: &str, step: XaStep, offset: u64) -> XaEvent {
        XaEvent {
            xid: xid.to_owned(),
            step,
            at: (
                BinlogFile {
                    file: "binlog.000001".to_owned(),
                    offset,
                },
                None,
            ),
        }
    }

    fn at(offset: u64) -> BinlogFile {
        BinlogFile {
            file: "binlog.000001".to_owned(),
            offset,
        }
    }

    #[test]
    fn covers_a_commit_after_a_received_prepare_and_returns_a_skipped_one_or_a_lone_commit() {
        let sent = [
            event("a", XaStep::Prepare, 10),
            event("a", XaStep::Commit, 20),
            event("b", XaStep::Commit, 40),
            event("c", XaStep::Commit, 50),
            event("d", XaStep::Rollback, 60),
        ];
        let skipped = [event("b", XaStep::Prepare, 30)];

        let uncovered = match_commits(&sent, &skipped).unwrap();

        assert_eq!(
            uncovered,
            Uncovered {
                prepares: vec![("b".to_owned(), (at(30), None))],
                lone: vec![("c".to_owned(), at(50))],
            }
        );
    }

    #[test]
    fn matches_a_commit_with_the_latest_prepare_of_its_xid_before_it() {
        // the XID is used again after the commit: the skipped prepare after it is another transaction
        let sent = [event("a", XaStep::Commit, 20)];
        let skipped = [event("a", XaStep::Prepare, 10), event("a", XaStep::Prepare, 30)];

        let uncovered = match_commits(&sent, &skipped).unwrap();

        assert_eq!(uncovered.prepares, [("a".to_owned(), (at(10), None))]);
    }

    #[test]
    fn fails_on_a_commit_after_a_decision_of_its_xid_without_a_prepare_between() {
        let sent = [event("a", XaStep::Commit, 30)];
        let skipped = [event("a", XaStep::Prepare, 10), event("a", XaStep::Rollback, 20)];

        let err = match_commits(&sent, &skipped).unwrap_err().to_string();

        assert!(
            err.contains("binlog.000001:30") && err.contains("binlog.000001:20"),
            "{err}"
        );
    }

    #[test]
    fn takes_the_latest_prepare_of_a_region_and_fails_on_a_decision_after_it() {
        let region = [
            event("a", XaStep::Prepare, 10),
            event("a", XaStep::Commit, 20),
            event("a", XaStep::Prepare, 30),
            event("b", XaStep::Prepare, 40),
            event("b", XaStep::Rollback, 50),
        ];
        let mut wanted = vec![("a".to_owned(), at(100)), ("c".to_owned(), at(110))];
        let mut found = Vec::new();

        take_prepares(&region, &mut wanted, &mut found).unwrap();

        assert_eq!(found, [("a".to_owned(), (at(30), None))]);
        assert_eq!(wanted, [("c".to_owned(), at(110))]);
        let mut decided = vec![("b".to_owned(), at(120))];
        assert!(take_prepares(&region, &mut decided, &mut found).is_err());
    }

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
    fn reads_the_xa_statements_the_binlog_holds_with_their_xid() {
        assert_eq!(
            read_xa_statement("XA START X'6f6e65',X'',1"),
            Some((XaStatement::Start, "X'6f6e65',X'',1".to_owned()))
        );
        assert_eq!(
            read_xa_statement("XA COMMIT X'54776f',X'622071',7"),
            Some((XaStatement::Commit, "X'54776f',X'622071',7".to_owned()))
        );
        assert_eq!(
            read_xa_statement("XA ROLLBACK X'ab01',X'',-1"),
            Some((XaStatement::Rollback, "X'ab01',X'',-1".to_owned()))
        );
        assert_eq!(read_xa_statement("XA END X'6f6e65',X'',1"), None);
        assert_eq!(read_xa_statement("INSERT INTO xa VALUES (1)"), None);
    }

    #[test]
    fn fails_on_a_body_shorter_or_longer_than_its_lengths() {
        let full = [0, 1, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, b'o', b'n', b'e'];

        for body in [&full[..0], &full[..9], &full[..15], &[&full[..], b"x"].concat()[..]] {
            assert!(read_xa_prepare(body).is_err(), "{body:?}");
        }
    }
}
