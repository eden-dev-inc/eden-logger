//! Opt-in typed logs with immutable declarations and bounded, reusable batches.
//!
//! Register a static [`Template`] once per [`Sink`]. Record arguments in a
//! producer-local [`Batch`] and submit the batch by ownership. A reader can
//! inspect typed arguments directly or render a [`Record`] on demand.
//! Staging and submission are in-memory operations. Neither implies durability.
//!
//! This is a separate destination. It does not change the text writer or
//! replace an installed structured sink. Use [`Batch::push_log`] to include
//! ordinary structured logs, or [`Batch::push_raw`] for unparsed text.

use crate::{LogAudience, LogLevel};
use std::fmt;

mod batch;
mod sink;

pub use batch::{Batch, Record};
pub use sink::{Limits, Receiver, Registered, Sink};

/// A failure leaves previously staged records intact.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Error {
    /// Zero or unrepresentable storage limits, or reservation failed.
    InvalidCapacity,
    /// A template has invalid literals, names or rendering rules.
    InvalidTemplate,
    /// The same ID was already bound to a different definition.
    Conflict,
    /// The template belongs to a different sink.
    ForeignTemplate,
    /// The supplied number, types or presence of arguments disagree with the declaration.
    InvalidArguments,
    /// A timestamp cannot be represented as unsigned Unix nanoseconds.
    InvalidTime,
    /// No free batch, template slot, record, value or payload space remains.
    Full,
    /// The reader has no pending batches.
    Empty,
    /// The sink has been shut down or the reader has been dropped.
    Closed,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidCapacity => "invalid declared sink capacity or allocation failed",
            Self::InvalidTemplate => "invalid template definition",
            Self::Conflict => "template ID already has another definition",
            Self::ForeignTemplate => "template registered with a different sink",
            Self::InvalidArguments => "arguments do not match template",
            Self::InvalidTime => "timestamp outside Unix nanosecond range",
            Self::Full => "declared sink capacity exhausted",
            Self::Empty => "no pending batches",
            Self::Closed => "declared sink is closed",
        })
    }
}

impl std::error::Error for Error {}

/// A scalar type that can occupy a parameter slot.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Kind {
    Bool,
    I64,
    U64,
    F64,
    Text,
    Bytes,
}

/// A typed scalar. The public [`Value`] view borrows its variable-length data.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Scalar<Text, Bytes> {
    /// Absent, distinct from an empty value or zero.
    Missing,
    Bool(bool),
    I64(i64),
    U64(u64),
    /// Original IEEE-754 bits, including NaN payloads and negative zero.
    F64Bits(u64),
    Text(Text),
    Bytes(Bytes),
}

/// Input and readback view of one scalar.
pub type Value<'a> = Scalar<&'a str, &'a [u8]>;
/// A name and a typed value. Attribute order and duplicate keys are preserved.
pub type Attribute<'a> = (&'a str, Value<'a>);

/// A rule applied only when a consumer formats the record.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Render {
    /// Standard scalar display. Bytes use two lowercase hexadecimal digits per byte.
    Display,
    /// Quoted, escaped Rust debug representation of text.
    Quoted,
    /// Decimal integer, left-padded with zeros to a minimum width.
    Decimal(u8),
    /// Integer in lowercase hexadecimal, left-padded with zeros to a minimum width.
    Hex(u8),
    /// Floating point with the requested number of fractional digits.
    Fixed(u8),
}

/// One ordered component of a declared message.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Parameter {
    /// Unique, nonempty field name within this declaration.
    pub name: &'static str,
    pub kind: Kind,
    /// Descriptive unit. Include visible unit suffixes in the literals.
    pub unit: Option<&'static str>,
    /// `None` makes the parameter required. Otherwise missing values render as this text.
    pub missing: Option<&'static str>,
    pub render: Render,
}

impl Parameter {
    fn valid(&self) -> bool {
        !self.name.is_empty()
            && match self.render {
                Render::Display => true,
                Render::Quoted => self.kind == Kind::Text,
                Render::Decimal(_) | Render::Hex(_) => matches!(self.kind, Kind::I64 | Kind::U64),
                Render::Fixed(_) => self.kind == Kind::F64,
            }
    }

    fn accepts(&self, value: Value<'_>) -> bool {
        let kind = match value {
            Value::Missing => return self.missing.is_some(),
            Value::Bool(_) => Kind::Bool,
            Value::U64(_) => Kind::U64,
            Value::I64(_) => Kind::I64,
            Value::F64Bits(_) => Kind::F64,
            Value::Text(_) => Kind::Text,
            Value::Bytes(_) => Kind::Bytes,
        };
        self.kind == kind
    }

    fn write(&self, value: Value<'_>, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (self.render, value) {
            (_, Value::Missing) => f.write_str(self.missing.ok_or(fmt::Error)?),
            (Render::Quoted, Value::Text(text)) => write!(f, "{text:?}"),
            (Render::Decimal(n), Value::U64(v)) => write!(f, "{v:0width$}", width = usize::from(n)),
            (Render::Decimal(n), Value::I64(v)) => write!(f, "{v:0width$}", width = usize::from(n)),
            (Render::Hex(n), Value::U64(v)) => write!(f, "{v:0width$x}", width = usize::from(n)),
            (Render::Hex(n), Value::I64(v)) => write!(f, "{v:0width$x}", width = usize::from(n)),
            (Render::Fixed(n), Value::F64Bits(bits)) => write!(f, "{:.*}", usize::from(n), f64::from_bits(bits)),
            (Render::Display, Value::Bool(v)) => write!(f, "{v}"),
            (Render::Display, Value::U64(v)) => write!(f, "{v}"),
            (Render::Display, Value::I64(v)) => write!(f, "{v}"),
            (Render::Display, Value::F64Bits(bits)) => write!(f, "{}", f64::from_bits(bits)),
            (Render::Display, Value::Text(text)) => f.write_str(text),
            (Render::Display, Value::Bytes(bytes)) => {
                for byte in bytes {
                    write!(f, "{byte:02x}")?;
                }
                Ok(())
            }
            _ => Err(fmt::Error),
        }
    }
}

/// Static definition shared across events. Change the ID when its meaning changes.
#[derive(Debug, Eq, PartialEq)]
pub struct Template {
    /// Application-assigned, versioned identity. A sink compares complete definitions.
    pub id: &'static str,
    pub level: LogLevel,
    pub audience: LogAudience,
    /// Prefix, text between successive values, then suffix (one more than the argument count).
    pub literals: &'static [&'static str],
    pub parameters: &'static [Parameter],
}

impl Template {
    fn valid(&self) -> bool {
        !self.id.is_empty()
            && self.literals.len() == self.parameters.len() + 1
            && self
                .parameters
                .iter()
                .enumerate()
                .all(|(i, parameter)| parameter.valid() && !self.parameters[..i].iter().any(|previous| previous.name == parameter.name))
    }
}

/// Resource and instrumentation scope shared by a batch.
#[derive(Clone, Copy, Debug, Default)]
pub struct Source<'a> {
    pub resource: &'a [Attribute<'a>],
    pub resource_schema_url: &'a str,
    pub scope_name: &'a str,
    pub scope_version: &'a str,
    pub scope: &'a [Attribute<'a>],
    pub scope_schema_url: &'a str,
}

/// Explicit clocks and per-event context. Both clocks count nanoseconds since the Unix epoch.
#[derive(Clone, Copy, Debug, Default)]
pub struct Context<'a> {
    pub timestamp_unix_nanos: u64,
    pub observed_timestamp_unix_nanos: u64,
    pub trace_id: Option<&'a str>,
    pub span_id: Option<&'a str>,
    pub flags: u32,
    pub labels: &'a [(&'a str, &'a str)],
    pub attributes: &'a [Attribute<'a>],
}

/// The result of applying logging gates and staging a single event.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[must_use]
pub enum Outcome {
    /// Accepted into the producer's local batch.
    Staged,
    /// Disabled by the level, audience or runtime filter.
    Filtered,
}

fn enabled(level: LogLevel, audience: LogAudience) -> bool {
    let compiled = match level {
        LogLevel::Trace => cfg!(feature = "log-trace"),
        LogLevel::Debug => cfg!(feature = "log-debug"),
        LogLevel::Info => cfg!(feature = "log-info"),
        LogLevel::Warn => cfg!(feature = "log-warn"),
        LogLevel::Error => cfg!(feature = "log-error"),
    };
    let visible = match audience {
        LogAudience::Client => cfg!(feature = "log-client"),
        LogAudience::Internal => cfg!(feature = "log-internal"),
        LogAudience::Both => cfg!(feature = "log-both"),
    };
    compiled && visible && crate::should_log(level)
}
