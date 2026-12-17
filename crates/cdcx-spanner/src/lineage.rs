//! Which partitions of a change stream a read has queried, and how far each has sent its changes.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use crate::record::ChildPartition;
use crate::{Error, Result, SpannerPosition};

/// A partition of the change stream: the root (no token) or one the stream split or merged into.
pub(crate) type Token = Option<String>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    /// announced, but a parent has not ended
    Waiting,
    Running,
    Ended,
}

#[derive(Debug)]
struct Partition {
    parents: Vec<Token>,
    start: SpannerPosition,
    state: State,
    /// every change of the partition committed at or before it was received
    received_through: SpannerPosition,
    /// when the partition last sent something
    last_heard: Instant,
}

impl Partition {
    fn new(parents: Vec<Token>, start: SpannerPosition) -> Self {
        Self {
            parents,
            start,
            state: State::Waiting,
            received_through: start.before(),
            last_heard: Instant::now(),
        }
    }
}

/// The partitions of one read. A partition is queried once all its parents ended, as the change stream asks, so
/// the changes of a key arrive in commit order across a split or a merge.
#[derive(Debug)]
pub(crate) struct Lineage {
    partitions: HashMap<Token, Partition>,
    stop: SpannerPosition,
}

impl Lineage {
    /// A read from `start` to `stop`, whose first partition is the root.
    pub(crate) fn new(start: SpannerPosition, stop: SpannerPosition) -> Self {
        Self {
            partitions: HashMap::from([(None, Partition::new(Vec::new(), start))]),
            stop,
        }
    }

    /// The partitions whose parents have all ended, each with its start, which are running from now on.
    pub(crate) fn start_ready(&mut self) -> Vec<(Token, SpannerPosition)> {
        let mut ready: Vec<(Token, SpannerPosition)> = self
            .partitions
            .iter()
            .filter(|(_, partition)| {
                partition.state == State::Waiting
                    && partition.parents.iter().all(|parent| {
                        self.partitions
                            .get(parent)
                            .is_some_and(|parent| parent.state == State::Ended)
                    })
            })
            .map(|(token, partition)| (token.clone(), partition.start))
            .collect();
        ready.sort();
        for (token, _) in &ready {
            if let Some(partition) = self.partitions.get_mut(token) {
                partition.state = State::Running;
                partition.last_heard = Instant::now();
            }
        }
        ready
    }

    /// Records that a running partition sent everything committed at or before `through`.
    pub(crate) fn receive(&mut self, token: &Token, through: SpannerPosition) -> Result<()> {
        let partition = self.running(token)?;
        partition.received_through = partition.received_through.max(through);
        partition.last_heard = Instant::now();
        Ok(())
    }

    /// Records the partitions a running one splits or merges into from `start` on. The root's children name no
    /// parent, as the root has no token; they follow the root. A merged partition is announced by each of its
    /// parents and read once.
    pub(crate) fn announce(
        &mut self,
        from: &Token,
        start: SpannerPosition,
        children: Vec<ChildPartition>,
    ) -> Result<()> {
        self.running(from)?;
        for child in children {
            let parents = match child.parents.is_empty() {
                true => vec![from.clone()],
                false => child.parents.into_iter().map(Some).collect(),
            };
            let stop = self.stop;
            self.partitions.entry(Some(child.token)).or_insert_with(|| {
                let mut partition = Partition::new(parents, start);
                // a partition that starts after the stop holds no change the read wants, and is never queried
                if start > stop {
                    partition.state = State::Ended;
                }
                partition
            });
        }
        Ok(())
    }

    pub(crate) fn end(&mut self, token: &Token) -> Result<()> {
        self.running(token)?.state = State::Ended;
        Ok(())
    }

    /// Up to where every partition sent its changes: the read's stop once all ended.
    pub(crate) fn passed(&self) -> SpannerPosition {
        self.partitions
            .values()
            .filter(|partition| partition.state != State::Ended)
            .map(|partition| partition.received_through)
            .min()
            .unwrap_or(self.stop)
    }

    pub(crate) fn all_ended(&self) -> bool {
        self.partitions
            .values()
            .all(|partition| partition.state == State::Ended)
    }

    /// Fails when no partition runs while some still wait: a parent they name never ended, so they never start.
    pub(crate) fn check_orphans(&self) -> Result<()> {
        if self
            .partitions
            .values()
            .any(|partition| partition.state == State::Running)
        {
            return Ok(());
        }
        let mut waiting: Vec<String> = self
            .partitions
            .iter()
            .filter(|(_, partition)| partition.state == State::Waiting)
            .map(|(token, _)| describe(token))
            .collect();
        if waiting.is_empty() {
            return Ok(());
        }
        waiting.sort();
        Err(Error::OrphanPartitions {
            partitions: waiting.join(", "),
        })
    }

    /// Fails when a running partition has sent nothing, not even a heartbeat, for `timeout` since `resumed`: the
    /// time before it, when the caller held a batch, is not silence.
    pub(crate) fn check_silence(&self, resumed: Instant, timeout: Duration) -> Result<()> {
        for (token, partition) in &self.partitions {
            if partition.state != State::Running {
                continue;
            }
            let silent = partition.last_heard.max(resumed).elapsed();
            if silent >= timeout {
                return Err(Error::PartitionSilent {
                    partition: describe(token),
                    seconds: silent.as_secs(),
                });
            }
        }
        Ok(())
    }

    fn running(&mut self, token: &Token) -> Result<&mut Partition> {
        match self.partitions.get_mut(token) {
            Some(partition) if partition.state == State::Running => Ok(partition),
            _ => Err(Error::Record {
                partition: describe(token),
                message: "a record of a partition the read is not querying".to_owned(),
            }),
        }
    }
}

pub(crate) fn describe(token: &Token) -> String {
    match token {
        None => "root".to_owned(),
        Some(token) => token.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(text: &str) -> SpannerPosition {
        text.parse().unwrap()
    }

    fn child(token: &str, parents: &[&str]) -> ChildPartition {
        ChildPartition {
            token: token.to_owned(),
            parents: parents.iter().map(|parent| (*parent).to_owned()).collect(),
        }
    }

    fn token(name: &str) -> Token {
        Some(name.to_owned())
    }

    fn names(ready: Vec<(Token, SpannerPosition)>) -> Vec<String> {
        ready.into_iter().map(|(token, _)| describe(&token)).collect()
    }

    #[test]
    fn queries_the_root_then_its_children_once_it_ended() {
        let start = at("2024-01-01T00:00:00Z");
        let mut lineage = Lineage::new(start, at("2024-01-01T00:01:00Z"));

        assert_eq!(names(lineage.start_ready()), ["root"]);
        lineage
            .announce(&None, start, vec![child("a", &[]), child("b", &[])])
            .unwrap();
        assert!(lineage.start_ready().is_empty());
        lineage.end(&None).unwrap();

        assert_eq!(names(lineage.start_ready()), ["a", "b"]);
    }

    #[test]
    fn queries_split_children_after_their_parent() {
        let start = at("2024-01-01T00:00:00Z");
        let split = at("2024-01-01T00:00:05Z");
        let mut lineage = Lineage::new(start, at("2024-01-01T00:01:00Z"));
        lineage.start_ready();
        lineage.announce(&None, start, vec![child("a", &[])]).unwrap();
        lineage.end(&None).unwrap();
        lineage.start_ready();

        lineage
            .announce(&token("a"), split, vec![child("a1", &["a"]), child("a2", &["a"])])
            .unwrap();
        assert!(lineage.start_ready().is_empty());
        lineage.end(&token("a")).unwrap();
        let ready = lineage.start_ready();

        assert_eq!(ready, [(token("a1"), split), (token("a2"), split)]);
    }

    #[test]
    fn queries_a_merged_child_once_after_all_its_parents() {
        let start = at("2024-01-01T00:00:00Z");
        let merge = at("2024-01-01T00:00:05Z");
        let mut lineage = Lineage::new(start, at("2024-01-01T00:01:00Z"));
        lineage.start_ready();
        lineage
            .announce(&None, start, vec![child("a", &[]), child("b", &[])])
            .unwrap();
        lineage.end(&None).unwrap();
        lineage.start_ready();

        lineage
            .announce(&token("a"), merge, vec![child("m", &["a", "b"])])
            .unwrap();
        lineage.end(&token("a")).unwrap();
        assert!(lineage.start_ready().is_empty());
        lineage
            .announce(&token("b"), merge, vec![child("m", &["a", "b"])])
            .unwrap();
        lineage.end(&token("b")).unwrap();

        assert_eq!(names(lineage.start_ready()), ["m"]);
        assert!(lineage.start_ready().is_empty());
    }

    #[test]
    fn fails_on_a_child_whose_parent_never_ends() {
        let start = at("2024-01-01T00:00:00Z");
        let mut lineage = Lineage::new(start, at("2024-01-01T00:01:00Z"));
        lineage.start_ready();
        lineage
            .announce(&None, start, vec![child("orphan", &["unknown"])])
            .unwrap();
        lineage.end(&None).unwrap();

        assert!(lineage.start_ready().is_empty());
        let err = lineage.check_orphans().unwrap_err().to_string();

        assert!(err.contains("orphan"), "{err}");
    }

    #[test]
    fn passes_the_earliest_point_every_unended_partition_sent_its_changes_to() {
        let start = at("2024-01-01T00:00:00Z");
        let stop = at("2024-01-01T00:01:00Z");
        let mut lineage = Lineage::new(start, at("2024-01-01T00:01:00Z"));
        lineage.start_ready();
        lineage
            .announce(&None, start, vec![child("a", &[]), child("b", &[])])
            .unwrap();
        lineage.end(&None).unwrap();
        lineage.start_ready();

        lineage.receive(&token("a"), at("2024-01-01T00:00:30Z")).unwrap();
        assert_eq!(lineage.passed(), start.before());
        lineage.receive(&token("b"), at("2024-01-01T00:00:10Z")).unwrap();
        assert_eq!(lineage.passed(), at("2024-01-01T00:00:10Z"));
        lineage.end(&token("b")).unwrap();
        assert_eq!(lineage.passed(), at("2024-01-01T00:00:30Z"));
        lineage.end(&token("a")).unwrap();

        assert_eq!(lineage.passed(), stop);
        assert!(lineage.all_ended());
    }

    #[test]
    fn never_queries_a_child_that_starts_after_the_stop() {
        let start = at("2024-01-01T00:00:00Z");
        let mut lineage = Lineage::new(start, at("2024-01-01T00:01:00Z"));
        lineage.start_ready();
        lineage
            .announce(&None, at("2024-01-01T00:02:00Z"), vec![child("late", &[])])
            .unwrap();
        lineage.end(&None).unwrap();

        assert!(lineage.start_ready().is_empty());
        assert!(lineage.all_ended());
    }

    #[test]
    fn rejects_a_record_of_a_partition_it_is_not_querying() {
        let mut lineage = Lineage::new(at("2024-01-01T00:00:00Z"), at("2024-01-01T00:01:00Z"));

        assert!(lineage.receive(&token("x"), at("2024-01-01T00:00:01Z")).is_err());
    }
}
