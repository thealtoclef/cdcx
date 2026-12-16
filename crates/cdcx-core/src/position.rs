use std::fmt;
use std::str::FromStr;

/// A point in a source's change stream: a plain value the caller stores and passes back to resume, never one the
/// reader persists. Its text form is what a caller stores; parsing it gives the same position back.
pub trait Position: Clone + Ord + fmt::Display + fmt::Debug + FromStr + Send + 'static {}
