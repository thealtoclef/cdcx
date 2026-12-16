use std::fmt;
use std::str::FromStr;

/// A point in a source's change stream: a plain value the caller stores and passes back to resume, never one the
/// reader persists. Its text form is what a caller stores; parsing it gives the same position back. Positions are
/// partially ordered: a MySQL GTID set is after another only when it holds every transaction of the other.
pub trait Position: Clone + PartialOrd + fmt::Display + fmt::Debug + FromStr + Send + 'static {}
