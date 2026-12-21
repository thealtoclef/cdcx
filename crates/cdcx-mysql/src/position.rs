use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use mysql_async::binlog::events::GtidEvent;
use mysql_common::packets::{GnoInterval, Sid, Tag};

use crate::Error;

/// A point in the binlog: a file and the byte offset of the event that follows, written as MySQL's file name and
/// the offset (`binlog.000003:1234`). Ordered by the file's sequence number, then the offset, so it holds only on
/// the server that wrote it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BinlogFile {
    pub file: String,
    pub offset: u64,
}

impl BinlogFile {
    /// The file's sequence number: the digits after its last dot, which MySQL increments for each new file.
    pub fn sequence(&self) -> Result<u64, Error> {
        file_sequence(&self.file)
    }

    /// The position as one number, the file's sequence number above the offset, for the per-row position column:
    /// MySQL caps a binlog file at 1 GiB, so an offset fits 32 bits.
    pub fn as_u64(&self) -> Result<u64, Error> {
        let sequence = self.sequence()?;
        match (sequence >> 32, self.offset >> 32) {
            (0, 0) => Ok(sequence << 32 | self.offset),
            _ => Err(Error::InvalidPosition {
                text: self.to_string(),
                message: "the file's sequence number and offset must each fit 32 bits".to_owned(),
            }),
        }
    }
}

fn file_sequence(file: &str) -> Result<u64, Error> {
    file.rsplit_once('.')
        .and_then(|(_, digits)| digits.parse().ok())
        .ok_or_else(|| Error::InvalidPosition {
            text: file.to_owned(),
            message: "a binlog file name ends in a dot and its sequence number".to_owned(),
        })
}

impl PartialOrd for BinlogFile {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        let mine = self.sequence().ok()?;
        let theirs = other.sequence().ok()?;
        Some((mine, self.offset).cmp(&(theirs, other.offset)))
    }
}

impl fmt::Display for BinlogFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.file, self.offset)
    }
}

impl FromStr for BinlogFile {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let invalid = |message: &str| Error::InvalidPosition {
            text: text.to_owned(),
            message: message.to_owned(),
        };
        let (file, offset) = text
            .rsplit_once(':')
            .ok_or_else(|| invalid("a binlog position is a file name, a colon and an offset"))?;
        let offset = offset
            .parse()
            .map_err(|_| invalid("the offset after the colon is not a number"))?;
        file_sequence(file)?;
        Ok(Self {
            file: file.to_owned(),
            offset,
        })
    }
}

/// The transactions a server has applied, as MySQL writes a GTID set: `uuid:1-5:7,uuid:tag:1-3`. A set is after
/// another when it holds every transaction of the other, so two sets from servers that diverged are not ordered.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct GtidSet {
    /// the intervals of each source, keyed by its uuid in lowercase and its tag (empty for none), inclusive, sorted
    /// and merged
    sources: BTreeMap<(String, String), Vec<(u64, u64)>>,
}

impl GtidSet {
    pub fn is_empty(&self) -> bool {
        self.sources.is_empty()
    }

    /// Whether the set holds one transaction.
    pub fn contains(&self, source: &(String, String), number: u64) -> bool {
        self.sources
            .get(source)
            .is_some_and(|intervals| intervals.iter().any(|&(start, end)| start <= number && number <= end))
    }

    /// Adds one transaction.
    pub fn insert(&mut self, source: (String, String), number: u64) {
        let intervals = self.sources.entry(source).or_default();
        intervals.push((number, number));
        merge(intervals);
    }

    /// The transactions of this set that `other` does not hold.
    pub(crate) fn difference(&self, other: &Self) -> Self {
        let mut sources = BTreeMap::new();
        for (source, intervals) in &self.sources {
            let theirs = other.sources.get(source).map_or(&[][..], Vec::as_slice);
            let mut left = Vec::new();
            // both lists are sorted and merged, so one pass over each: `next` is the first of theirs that can still
            // overlap an interval of this set
            let mut next = 0;
            for &(start, end) in intervals {
                // the first number of the interval not yet passed
                let mut from = start;
                let mut covered = false;
                while let Some(&(their_start, their_end)) = theirs.get(next) {
                    if their_end < from {
                        next += 1;
                        continue;
                    }
                    if end < their_start {
                        break;
                    }
                    if from < their_start {
                        left.push((from, their_start - 1));
                    }
                    if end <= their_end {
                        covered = true;
                        break;
                    }
                    from = their_end + 1;
                    next += 1;
                }
                if !covered {
                    left.push((from, end));
                }
            }
            if !left.is_empty() {
                sources.insert(source.clone(), left);
            }
        }
        Self { sources }
    }

    fn is_subset(&self, other: &Self) -> bool {
        self.difference(other).is_empty()
    }

    /// The set as the binlog dump request takes it: one entry per uuid and tag, with end-exclusive intervals.
    pub(crate) fn to_sids(&self) -> Result<Vec<Sid<'static>>, Error> {
        self.sources
            .iter()
            .map(|((uuid, tag), intervals)| {
                let invalid = |message: String| Error::InvalidPosition {
                    text: self.to_string(),
                    message,
                };
                let bytes = parse_uuid(uuid).ok_or_else(|| invalid(format!("{uuid} is not a uuid")))?;
                let mut sid = Sid::new(bytes).with_intervals(
                    intervals
                        .iter()
                        .map(|&(start, end)| GnoInterval::new(start, end + 1))
                        .collect(),
                );
                if !tag.is_empty() {
                    let tag = Tag::new(tag.clone()).map_err(|e| invalid(format!("tag {tag}: {e}")))?;
                    sid = sid.with_tag(tag);
                }
                Ok(sid)
            })
            .collect()
    }
}

/// The source and number of the transaction a GTID event starts.
/// A transaction's GTID, as its source (server uuid and tag) and number.
pub(crate) type Gtid = ((String, String), u64);

pub(crate) fn gtid_of(event: &GtidEvent) -> Gtid {
    let uuid = format_uuid(&event.sid());
    let tag = event.tag().map(|tag| tag.as_str().to_owned()).unwrap_or_default();
    ((uuid, tag), event.gno())
}

fn merge(intervals: &mut Vec<(u64, u64)>) {
    intervals.sort_unstable();
    let mut merged: Vec<(u64, u64)> = Vec::with_capacity(intervals.len());
    for &(start, end) in intervals.iter() {
        match merged.last_mut() {
            Some(last) if start <= last.1.saturating_add(1) => last.1 = last.1.max(end),
            _ => merged.push((start, end)),
        }
    }
    *intervals = merged;
}

fn parse_uuid(text: &str) -> Option<[u8; 16]> {
    let digits: Vec<u8> = text.bytes().filter(|&b| b != b'-').collect();
    let mut bytes = Vec::with_capacity(16);
    cdcx_core::types::decode_hex(&digits, &mut bytes)?;
    bytes.try_into().ok()
}

fn format_uuid(bytes: &[u8; 16]) -> String {
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

impl PartialOrd for GtidSet {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match (self.is_subset(other), other.is_subset(self)) {
            (true, true) => Some(Ordering::Equal),
            (true, false) => Some(Ordering::Less),
            (false, true) => Some(Ordering::Greater),
            (false, false) => None,
        }
    }
}

impl fmt::Display for GtidSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut previous: Option<&str> = None;
        for ((uuid, tag), intervals) in &self.sources {
            match previous {
                Some(last) if last == uuid => {}
                Some(_) => write!(f, ",{uuid}")?,
                None => write!(f, "{uuid}")?,
            }
            previous = Some(uuid);
            if !tag.is_empty() {
                write!(f, ":{tag}")?;
            }
            for &(start, end) in intervals {
                match start == end {
                    true => write!(f, ":{start}")?,
                    false => write!(f, ":{start}-{end}")?,
                }
            }
        }
        Ok(())
    }
}

impl FromStr for GtidSet {
    type Err = Error;

    /// Reads MySQL's text form, as `@@gtid_executed` writes it, line breaks included.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let invalid = |message: String| Error::InvalidPosition {
            text: text.to_owned(),
            message,
        };
        let mut set = Self::default();
        let compact: String = text.chars().filter(|c| !c.is_whitespace()).collect();
        for entry in compact.split(',').filter(|entry| !entry.is_empty()) {
            let mut parts = entry.split(':');
            let uuid = parts.next().unwrap_or_default().to_ascii_lowercase();
            parse_uuid(&uuid).ok_or_else(|| invalid(format!("{uuid} is not a uuid")))?;
            let mut tag = String::new();
            let mut any = false;
            for part in parts {
                // a tag starts with a letter or an underscore, an interval with a digit
                if part.starts_with(|c: char| c.is_ascii_lowercase() || c == '_') {
                    tag = part.to_owned();
                    continue;
                }
                let (start, end) = match part.split_once('-') {
                    Some((start, end)) => (start, end),
                    None => (part, part),
                };
                let (start, end) = start
                    .parse::<u64>()
                    .ok()
                    .zip(end.parse::<u64>().ok())
                    .filter(|&(start, end)| 0 < start && start <= end)
                    .ok_or_else(|| invalid(format!("{part} is not an interval of transaction numbers")))?;
                let intervals = set.sources.entry((uuid.clone(), tag.clone())).or_default();
                intervals.push((start, end));
                merge(intervals);
                any = true;
            }
            if !any {
                return Err(invalid(format!("{entry} has no transaction numbers")));
            }
        }
        Ok(set)
    }
}

/// Native binlog coordinates together with the UUID of the server that wrote them.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FilePosition {
    pub file: BinlogFile,
    /// The server's `@@GLOBAL.server_uuid`, in its lowercase hyphenated form.
    pub server_uuid: String,
}

/// Where a read starts or stops: a file position tied to the server that wrote it, or a GTID set, which needs
/// `gtid_mode=ON` and can carry over to another server after a failover. Written with its kind first:
/// `file:<server-uuid>:binlog.000003:1234` or `gtid:<server-uuid>:1-5`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum MysqlPosition {
    File(FilePosition),
    Gtid(GtidSet),
}

/// The kind of position a read takes and returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PositionKind {
    File,
    Gtid,
}

impl MysqlPosition {
    pub fn kind(&self) -> PositionKind {
        match self {
            Self::File(_) => PositionKind::File,
            Self::Gtid(_) => PositionKind::Gtid,
        }
    }
}

impl PartialOrd for MysqlPosition {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Self::File(mine), Self::File(theirs)) if mine.server_uuid == theirs.server_uuid => {
                mine.file.partial_cmp(&theirs.file)
            }
            (Self::Gtid(mine), Self::Gtid(theirs)) => mine.partial_cmp(theirs),
            _ => None,
        }
    }
}

impl fmt::Display for MysqlPosition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::File(position) => write!(f, "file:{}:{}", position.server_uuid, position.file),
            Self::Gtid(set) => write!(f, "gtid:{set}"),
        }
    }
}

impl FromStr for MysqlPosition {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text.split_once(':') {
            Some(("file", position)) => {
                let (uuid, file) = position
                    .split_once(':')
                    .filter(|(uuid, _)| {
                        uuid.len() == 36
                            && [8, 13, 18, 23].into_iter().all(|i| uuid.as_bytes()[i] == b'-')
                            && parse_uuid(uuid).is_some()
                    })
                    .ok_or_else(|| Error::InvalidPosition {
                        text: text.to_owned(),
                        message:
                            "a file position must include its server UUID: `file:<server-uuid>:<filename>:<offset>`"
                                .to_owned(),
                    })?;
                Ok(Self::File(FilePosition {
                    file: file.parse()?,
                    server_uuid: uuid.to_ascii_lowercase(),
                }))
            }
            Some(("gtid", set)) => Ok(Self::Gtid(set.parse()?)),
            _ => Err(Error::InvalidPosition {
                text: text.to_owned(),
                message: "a position starts with its kind, `file:` or `gtid:`".to_owned(),
            }),
        }
    }
}

cdcx_core::serialize_as_text!(MysqlPosition);

impl cdcx_core::Position for MysqlPosition {}

#[cfg(test)]
mod tests {
    use super::*;

    const UUID: &str = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
    const OTHER: &str = "4e11fa47-71ca-11e1-9e33-c80aa9429562";

    #[test]
    fn reads_and_writes_a_file_position_ordered_only_on_its_server() {
        let early: MysqlPosition = format!("file:{UUID}:binlog.000009:900").parse().unwrap();
        let late: MysqlPosition = format!("file:{UUID}:binlog.000010:4").parse().unwrap();
        let elsewhere: MysqlPosition = format!("file:{OTHER}:binlog.000010:4").parse().unwrap();

        assert_eq!(early.to_string(), format!("file:{UUID}:binlog.000009:900"));
        assert!(early < late);
        assert_eq!(late.partial_cmp(&elsewhere), None);
        let MysqlPosition::File(late) = late else { panic!() };
        assert_eq!(late.server_uuid, UUID);
        assert_eq!(late.file.to_string(), "binlog.000010:4");
        assert_eq!(late.file.as_u64().unwrap(), 10 << 32 | 4);
    }

    #[test]
    fn reads_a_gtid_set_as_mysql_writes_it_and_writes_it_back_merged() {
        let text = format!("gtid:{}:1-5:7,\n{OTHER}:3, {UUID}:6", UUID.to_uppercase());

        let position: MysqlPosition = text.parse().unwrap();

        assert_eq!(position.to_string(), format!("gtid:{UUID}:1-7,{OTHER}:3"));
    }

    #[test]
    fn reads_tagged_gtids() {
        let set: GtidSet = format!("{UUID}:1-3:audit:1-2").parse().unwrap();

        assert!(set.contains(&(UUID.to_owned(), "audit".to_owned()), 2));
        assert!(!set.contains(&(UUID.to_owned(), "audit".to_owned()), 3));
        assert_eq!(set.to_string(), format!("{UUID}:1-3:audit:1-2"));
        assert_eq!(set.to_sids().unwrap().len(), 2);
    }

    #[test]
    fn subtracts_the_transactions_of_another_set() {
        let set: GtidSet = format!("{UUID}:1-10:20-30,{OTHER}:1-5,{UUID}:tag:1-3").parse().unwrap();
        let other: GtidSet = format!("{UUID}:3-4:10-25,{OTHER}:1-5").parse().unwrap();

        assert_eq!(
            set.difference(&other).to_string(),
            format!("{UUID}:1-2:5-9:26-30:tag:1-3")
        );
        let spanning: GtidSet = format!("{UUID}:2-6").parse().unwrap();
        let split: GtidSet = format!("{UUID}:1-3:5-7:9").parse().unwrap();
        assert_eq!(split.difference(&spanning).to_string(), format!("{UUID}:1:7:9"));
        assert!(other.difference(&other).is_empty());
        assert_eq!(GtidSet::default().difference(&set), GtidSet::default());
    }

    #[test]
    fn orders_gtid_sets_by_inclusion_only() {
        let small: GtidSet = format!("{UUID}:1-3").parse().unwrap();
        let large: GtidSet = format!("{UUID}:1-5").parse().unwrap();
        let apart: GtidSet = format!("{OTHER}:1-5").parse().unwrap();

        assert!(small < large);
        assert_eq!(small.partial_cmp(&apart), None);
    }

    #[test]
    fn adds_a_transaction_next_to_an_interval_by_extending_it() {
        let mut set: GtidSet = format!("{UUID}:1-3").parse().unwrap();

        set.insert((UUID.to_owned(), String::new()), 4);

        assert_eq!(set.to_string(), format!("{UUID}:1-4"));
    }

    #[test]
    fn rejects_a_position_without_its_kind_or_with_a_malformed_value() {
        assert!("binlog.000003:4".parse::<MysqlPosition>().is_err());
        assert!("file:binlog.000003:4".parse::<MysqlPosition>().is_err());
        assert!("file:not-a-uuid:binlog.000003:4".parse::<MysqlPosition>().is_err());
        assert!(format!("file:{UUID}:binlog:4").parse::<MysqlPosition>().is_err());
        assert!(format!("gtid:{UUID}:5-3").parse::<MysqlPosition>().is_err());
        assert!("gtid:not-a-uuid:1".parse::<MysqlPosition>().is_err());
    }
}
