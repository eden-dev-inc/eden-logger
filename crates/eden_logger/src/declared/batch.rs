//! The same storage moves from producer to queue to reader and back.
//! Internal ranges stay valid when the batch changes hands.

use super::sink::Pool;
use super::{Attribute, Context, Error, Limits, Outcome, Parameter, Registered, Scalar, Source, Template, Value};
use crate::{EdenLog, FieldWriter, LogAudience, LogLevel, RequestFields};
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

type Span = Range<usize>;
type Stored = Scalar<Span, Span>;
type Field = (Span, Stored);

enum Body {
    Declared(&'static Template, Span),
    Raw(Span),
}

struct Row {
    timestamp: u64,
    observed: u64,
    level: LogLevel,
    audience: LogAudience,
    trace: Option<Span>,
    span: Option<Span>,
    flags: u32,
    labels: Span,
    attributes: Span,
    body: Body,
}

#[derive(Default)]
struct Origin {
    resource: Span,
    resource_schema_url: Span,
    scope: Span,
    scope_name: Span,
    scope_version: Span,
    scope_schema_url: Span,
}

pub(super) struct Storage {
    limits: Limits,
    origin: Origin,
    rows: Vec<Row>,
    values: Vec<Field>,
    bytes: Vec<u8>,
}

impl Storage {
    pub(super) fn storage_bytes(limits: Limits) -> Option<usize> {
        size_of::<Self>()
            .checked_add(limits.records.checked_mul(size_of::<Row>())?)?
            .checked_add(limits.values.checked_mul(size_of::<Field>())?)?
            .checked_add(limits.bytes)
    }

    pub(super) fn new(limits: Limits) -> Result<Self, Error> {
        fn reserve<T>(capacity: usize) -> Result<Vec<T>, Error> {
            let mut buffer = Vec::new();
            buffer.try_reserve_exact(capacity).map_err(|_| Error::InvalidCapacity)?;
            Ok(buffer)
        }
        Ok(Self {
            limits,
            origin: Origin::default(),
            rows: reserve(limits.records)?,
            values: reserve(limits.values)?,
            bytes: reserve(limits.bytes)?,
        })
    }

    pub(super) fn clear(&mut self) {
        self.rows.clear();
        self.values.clear();
        self.bytes.clear();
    }

    fn copy(&mut self, data: &[u8]) -> Result<Span, Error> {
        let start = self.bytes.len();
        if data.len() > self.limits.bytes - start {
            return Err(Error::Full);
        }
        self.bytes.extend_from_slice(data);
        Ok(start..self.bytes.len())
    }

    fn text(&mut self, text: &str) -> Result<Span, Error> {
        self.copy(text.as_bytes())
    }

    fn put(&mut self, name: &str, value: Value<'_>) -> Result<(), Error> {
        if self.values.len() == self.limits.values {
            return Err(Error::Full);
        }
        let key = self.text(name)?;
        let stored = match value {
            Value::Missing => Stored::Missing,
            Value::Bool(v) => Stored::Bool(v),
            Value::U64(v) => Stored::U64(v),
            Value::I64(v) => Stored::I64(v),
            Value::F64Bits(v) => Stored::F64Bits(v),
            Value::Text(v) => Stored::Text(self.text(v)?),
            Value::Bytes(v) => Stored::Bytes(self.copy(v)?),
        };
        self.values.push((key, stored));
        Ok(())
    }

    fn put_fields(&mut self, fields: &[Attribute<'_>]) -> Result<Span, Error> {
        let start = self.values.len();
        for &(name, value) in fields {
            self.put(name, value)?;
        }
        Ok(start..self.values.len())
    }

    fn string(&self, span: &Span) -> &str {
        std::str::from_utf8(&self.bytes[span.clone()]).expect("text ranges contain only complete UTF-8 strings")
    }

    fn value(&self, value: &Stored) -> Value<'_> {
        match value {
            Stored::Missing => Value::Missing,
            Stored::Bool(v) => Value::Bool(*v),
            Stored::U64(v) => Value::U64(*v),
            Stored::I64(v) => Value::I64(*v),
            Stored::F64Bits(v) => Value::F64Bits(*v),
            Stored::Text(v) => Value::Text(self.string(v)),
            Stored::Bytes(v) => Value::Bytes(&self.bytes[v.clone()]),
        }
    }

    fn fields(&self, span: &Span) -> impl ExactSizeIterator<Item = Attribute<'_>> {
        self.values[span.clone()].iter().map(|(name, value)| (self.string(name), self.value(value)))
    }

    fn stage(
        &mut self,
        level: LogLevel,
        audience: LogAudience,
        context: Context<'_>,
        body: impl FnOnce(&mut Self) -> Result<Body, Error>,
    ) -> Result<(), Error> {
        if self.rows.len() == self.limits.records {
            return Err(Error::Full);
        }
        let bytes = self.bytes.len();
        let values = self.values.len();
        let result = (|| {
            let trace = context.trace_id.map(|s| self.text(s)).transpose()?;
            let span = context.span_id.map(|s| self.text(s)).transpose()?;
            for &(key, label) in context.labels {
                self.put(key, Value::Text(label))?;
            }
            let labels = values..self.values.len();
            let attributes = self.put_fields(context.attributes)?;
            let message = body(self)?;
            let end = match &message {
                Body::Declared(_, args) => args.start,
                Body::Raw(_) => self.values.len(),
            };
            self.rows.push(Row {
                timestamp: context.timestamp_unix_nanos,
                observed: context.observed_timestamp_unix_nanos,
                level,
                audience,
                trace,
                span,
                flags: context.flags,
                labels,
                attributes: attributes.start..end,
                body: message,
            });
            Ok(())
        })();
        if result.is_err() {
            self.values.truncate(values);
            self.bytes.truncate(bytes);
        }
        result
    }
}

/// Exclusive lease on one batch. Dropping an unsubmitted batch discards its
/// records. Dropping a received batch returns its storage to the same sink.
#[must_use = "submit the batch or drop it to recycle the storage"]
pub struct Batch {
    pool: Arc<Pool>,
    storage: Option<Box<Storage>>,
}

impl Batch {
    pub(super) fn new(pool: Arc<Pool>, storage: Box<Storage>) -> Self {
        Self { pool, storage: Some(storage) }
    }

    fn data(&self) -> &Storage {
        self.storage.as_deref().expect("live batch")
    }

    fn data_mut(&mut self) -> &mut Storage {
        self.storage.as_deref_mut().expect("live batch")
    }

    pub(super) fn set_source(&mut self, source: Source<'_>) -> Result<(), Error> {
        let data = self.data_mut();
        data.origin = Origin {
            resource: data.put_fields(source.resource)?,
            resource_schema_url: data.text(source.resource_schema_url)?,
            scope: data.put_fields(source.scope)?,
            scope_name: data.text(source.scope_name)?,
            scope_version: data.text(source.scope_version)?,
            scope_schema_url: data.text(source.scope_schema_url)?,
        };
        Ok(())
    }

    /// Stage typed arguments in declaration order. Transient bytes are copied
    /// once, with no rendering, locking, registry lookup or buffer growth.
    /// Guard expensive argument expressions with [`Registered::enabled`].
    pub fn push(&mut self, registered: &Registered, context: Context<'_>, arguments: &[Value<'_>]) -> Result<Outcome, Error> {
        if registered.pool.as_ptr() != Arc::as_ptr(&self.pool) {
            return Err(Error::ForeignTemplate);
        }
        if !registered.enabled() {
            return Ok(Outcome::Filtered);
        }
        let template = registered.template;
        if template.parameters.len() != arguments.len() {
            return Err(Error::InvalidArguments);
        }
        self.data_mut().stage(template.level, template.audience, context, |data| {
            let start = data.values.len();
            for (parameter, &value) in template.parameters.iter().zip(arguments) {
                if !parameter.accepts(value) {
                    return Err(Error::InvalidArguments);
                }
                data.put("", value)?;
            }
            Ok(Body::Declared(template, start..data.values.len()))
        })?;
        #[cfg(feature = "fast-telemetry-context")]
        crate::metrics::record_emitted(template.level, template.audience);
        Ok(Outcome::Staged)
    }

    /// Stage exact unparsed UTF-8 under the same gates as declared messages.
    pub fn push_raw(&mut self, level: LogLevel, audience: LogAudience, context: Context<'_>, text: &str) -> Result<Outcome, Error> {
        if !super::enabled(level, audience) {
            return Ok(Outcome::Filtered);
        }
        self.data_mut().stage(level, audience, context, |data| Ok(Body::Raw(data.text(text)?)))?;
        #[cfg(feature = "fast-telemetry-context")]
        crate::metrics::record_emitted(level, audience);
        Ok(Outcome::Staged)
    }

    /// Import an ordinary, already-emitted structured log without filtering or
    /// counting it twice. Preserve request fields in their structured types.
    /// Custom [`RequestFields`] code controls its own temporary allocations.
    pub fn push_log<R: RequestFields>(&mut self, log: &EdenLog<R>, observed_timestamp_unix_nanos: u64) -> Result<(), Error> {
        let fraction = log.timestamp.timestamp_subsec_nanos();
        let timestamp_unix_nanos = u64::try_from(log.timestamp.timestamp())
            .ok()
            .filter(|_| fraction < 1_000_000_000)
            .and_then(|s| s.checked_mul(1_000_000_000))
            .and_then(|base| base.checked_add(u64::from(fraction)))
            .ok_or(Error::InvalidTime)?;
        let context = Context {
            timestamp_unix_nanos,
            observed_timestamp_unix_nanos,
            trace_id: log.trace_id.as_deref(),
            span_id: log.span_id.as_deref(),
            ..Context::default()
        };
        self.data_mut().stage(log.level, log.audience, context, |data| {
            let message = data.text(&log.message)?;
            for (name, value) in [
                ("eden.feature", &log.feature),
                ("code.function.name", &log.function),
                ("code.file.path", &log.file),
                ("error.code", &log.error_code),
                ("error.type", &log.error_category),
            ] {
                if let Some(text) = value {
                    data.put(name, Value::Text(text))?;
                }
            }
            if let Some(line) = log.line {
                data.put("code.line.number", Value::U64(line.into()))?;
            }
            let mut fields = RequestWriter { data, result: Ok(()) };
            log.request.write_json(&mut fields);
            fields.result?;
            for (name, text) in &log.additional {
                data.put(name, Value::Text(text))?;
            }
            Ok(Body::Raw(message))
        })
    }

    /// Transfer storage to the reader. On shutdown the producer retains the
    /// full batch in the error, including all staged records.
    pub fn submit(mut self) -> Result<(), (Error, Self)> {
        match self.pool.submit(&mut self.storage) {
            Ok(()) => Ok(()),
            Err(error) => Err((error, self)),
        }
    }

    /// Resource attributes in input order.
    pub fn resource(&self) -> impl ExactSizeIterator<Item = Attribute<'_>> {
        self.data().fields(&self.data().origin.resource)
    }

    /// Schema URL supplied alongside the resource.
    pub fn resource_schema_url(&self) -> &str {
        self.data().string(&self.data().origin.resource_schema_url)
    }

    /// Scope attributes in input order.
    pub fn scope(&self) -> impl ExactSizeIterator<Item = Attribute<'_>> {
        self.data().fields(&self.data().origin.scope)
    }

    /// Instrumentation scope name.
    pub fn scope_name(&self) -> &str {
        self.data().string(&self.data().origin.scope_name)
    }

    /// Instrumentation scope version.
    pub fn scope_version(&self) -> &str {
        self.data().string(&self.data().origin.scope_version)
    }

    /// Schema URL supplied alongside the scope.
    pub fn scope_schema_url(&self) -> &str {
        self.data().string(&self.data().origin.scope_schema_url)
    }

    /// Borrow staged or received records in producer order.
    pub fn records(&self) -> impl ExactSizeIterator<Item = Record<'_>> {
        let data = self.data();
        data.rows.iter().map(move |row| Record {
            data,
            row,
            timestamp_unix_nanos: row.timestamp,
            observed_timestamp_unix_nanos: row.observed,
            trace_id: row.trace.as_ref().map(|v| data.string(v)),
            span_id: row.span.as_ref().map(|v| data.string(v)),
            flags: row.flags,
            level: row.level,
            audience: row.audience,
        })
    }
}

impl Drop for Batch {
    fn drop(&mut self) {
        if let Some(storage) = self.storage.take() {
            self.pool.recycle(storage);
        }
    }
}

impl fmt::Debug for Batch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Batch").field("records", &self.data().rows.len()).finish_non_exhaustive()
    }
}

/// A view tied to its batch. [`fmt::Display`] writes the message alone.
pub struct Record<'a> {
    data: &'a Storage,
    row: &'a Row,
    pub timestamp_unix_nanos: u64,
    pub observed_timestamp_unix_nanos: u64,
    pub trace_id: Option<&'a str>,
    pub span_id: Option<&'a str>,
    pub flags: u32,
    pub level: LogLevel,
    pub audience: LogAudience,
}

impl<'a> Record<'a> {
    /// The exact definition associated with these values, if declared.
    pub fn template(&self) -> Option<&'static Template> {
        match self.row.body {
            Body::Declared(template, _) => Some(template),
            Body::Raw(_) => None,
        }
    }

    /// For ordinary events and explicit fallback, the original message.
    pub fn raw(&self) -> Option<&'a str> {
        match &self.row.body {
            Body::Declared(..) => None,
            Body::Raw(text) => Some(self.data.string(text)),
        }
    }

    /// Slots in declaration order, including every missing value.
    pub fn arguments(&self) -> impl ExactSizeIterator<Item = (&'static Parameter, Value<'a>)> + 'a {
        let (parameters, span) = match &self.row.body {
            Body::Declared(template, span) => (template.parameters, span.clone()),
            Body::Raw(_) => (&[][..], 0..0),
        };
        let data = self.data;
        parameters.iter().zip(data.values[span].iter().map(move |(_, value)| data.value(value)))
    }

    /// Per-record fields, including request fields for ordinary logs.
    pub fn attributes(&self) -> impl ExactSizeIterator<Item = Attribute<'a>> + 'a {
        self.data.fields(&self.row.attributes)
    }

    /// String labels in input order, including duplicate keys.
    pub fn labels(&self) -> impl ExactSizeIterator<Item = (&'a str, &'a str)> + 'a {
        self.data.fields(&self.row.labels).map(|(key, value)| {
            let Value::Text(label) = value else {
                unreachable!("labels are always text")
            };
            (key, label)
        })
    }
}

impl fmt::Display for Record<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(template) = self.template() {
            f.write_str(template.literals[0])?;
            for ((parameter, value), literal) in self.arguments().zip(&template.literals[1..]) {
                parameter.write(value, f)?;
                f.write_str(literal)?;
            }
            Ok(())
        } else {
            f.write_str(self.raw().ok_or(fmt::Error)?)
        }
    }
}

/// Write custom request fields into the same fixed storage as the message.
struct RequestWriter<'a> {
    data: &'a mut Storage,
    result: Result<(), Error>,
}

impl RequestWriter<'_> {
    fn put(&mut self, key: &str, value: Value<'_>) {
        if self.result.is_ok() {
            self.result = self.data.put(key, value);
        }
    }
}

impl FieldWriter for RequestWriter<'_> {
    fn write_str(&mut self, key: &str, value: &str) {
        self.put(key, Value::Text(value));
    }

    fn write_u64(&mut self, key: &str, value: u64) {
        self.put(key, Value::U64(value));
    }

    fn write_i64(&mut self, key: &str, value: i64) {
        self.put(key, Value::I64(value));
    }

    fn write_bool(&mut self, key: &str, value: bool) {
        self.put(key, Value::Bool(value));
    }

    fn write_display(&mut self, key: &str, value: &dyn fmt::Display) {
        if self.result.is_err() {
            return;
        }
        self.result = (|| {
            if self.data.values.len() == self.data.limits.values {
                return Err(Error::Full);
            }
            let name = self.data.text(key)?;
            let start = self.data.bytes.len();
            fmt::write(self, format_args!("{value}")).map_err(|_| Error::Full)?;
            self.result?;
            self.data.values.push((name, Stored::Text(start..self.data.bytes.len())));
            Ok(())
        })();
    }
}

impl fmt::Write for RequestWriter<'_> {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        self.result = self.result.and_then(|()| self.data.text(s).map(|_| ()));
        self.result.map_err(|_| fmt::Error)
    }
}
