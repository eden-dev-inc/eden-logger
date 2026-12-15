//! External-crate exercise of the public API with real producer and reader lifetimes.
#![cfg(all(feature = "declared", feature = "log-info", feature = "log-internal"))]

use eden_logger::declared::{Context, Error, Kind, Limits, Outcome, Parameter, Render, Sink, Source, Template, Value};
use eden_logger::{FieldWriter, LogAudience, LogContext, LogLevel, LogTarget, RequestFields, WriterConfig, init, log_info, register_sink};
use std::sync::{Arc, Mutex};

const LIMITS: Limits = Limits {
    templates: 2,
    batches: 2,
    records: 3,
    values: 40,
    bytes: 1024,
};
const INFO: LogLevel = LogLevel::Info;
const INTERNAL: LogAudience = LogAudience::Internal;
const COUNT: Parameter = Parameter {
    name: "count",
    kind: Kind::U64,
    unit: Some("items"),
    missing: None,
    render: Render::Decimal(4),
};

const EVENT: Template = Template {
    id: "read.v1",
    level: INFO,
    audience: INTERNAL,
    literals: &["read ", " items in ", " ms ", " / ", " id=", " ok=", " bytes=", " code=", "!", ""],
    parameters: &[
        COUNT,
        Parameter {
            name: "duration",
            kind: Kind::F64,
            unit: Some("ms"),
            render: Render::Fixed(2),
            ..COUNT
        },
        Parameter {
            name: "name",
            kind: Kind::Text,
            unit: None,
            render: Render::Quoted,
            ..COUNT
        },
        Parameter {
            name: "detail",
            kind: Kind::Text,
            unit: None,
            render: Render::Display,
            missing: Some("<missing>"),
        },
        Parameter { name: "id", unit: None, render: Render::Hex(6), ..COUNT },
        Parameter {
            name: "ok",
            kind: Kind::Bool,
            unit: None,
            render: Render::Display,
            ..COUNT
        },
        Parameter {
            name: "bytes",
            kind: Kind::Bytes,
            unit: None,
            render: Render::Display,
            ..COUNT
        },
        Parameter {
            name: "code",
            kind: Kind::I64,
            unit: None,
            render: Render::Decimal(4),
            ..COUNT
        },
        Parameter {
            name: "sample",
            kind: Kind::F64,
            unit: None,
            render: Render::Display,
            ..COUNT
        },
    ],
};
const SMALL: Template = Template {
    id: "count.v1",
    literals: &["items: ", ""],
    parameters: &[COUNT],
    ..EVENT
};

#[test]
fn delayed_reader_recovers_clocks_source_fields_and_exact_rendering() {
    let (sink, reader) = Sink::new(LIMITS).expect("reserve");
    let event = sink.register(&EVENT).expect("register");
    let mut service = String::from("café\0worker");
    let mut bytes = [0xff, 0, 1];
    let mut batch = sink
        .batch(Source {
            resource: &[("service.name", Value::Text(&service)), ("instance", Value::I64(-12))],
            resource_schema_url: "r1",
            scope_name: "io",
            scope_version: "v1",
            scope: &[("sampled", Value::Bool(false))],
            scope_schema_url: "s1",
        })
        .expect("batch");
    let context = Context {
        timestamp_unix_nanos: 1_734_588_112_987_654_321,
        observed_timestamp_unix_nanos: 1_734_588_112_987_654_399,
        trace_id: Some("4bf92f3577b34da6a3ce929d0e0e4736"),
        span_id: Some("00f067aa0ba902b7"),
        flags: 0x1234,
        labels: &[("app", &service), ("zone", "")],
        attributes: &[
            ("region", Value::Text("a")),
            ("region", Value::Text("b")),
            ("bytes", Value::Bytes(&bytes)),
        ],
    };
    let nan = 0x7ff8_0000_0000_0011;
    for detail in [Value::Missing, Value::Text("")] {
        let values = [
            Value::U64(7),
            Value::F64Bits((-0.0f64).to_bits()),
            Value::Text("愛\"\n\0"),
            detail,
            Value::U64(0xbeef),
            Value::Bool(true),
            Value::Bytes(&bytes),
            Value::I64(-8),
            Value::F64Bits(nan),
        ];
        assert_eq!(batch.push(&event, context, &values), Ok(Outcome::Staged));
    }
    let next = sink.register(&SMALL).expect("new template");
    assert_eq!(batch.push(&next, Context::default(), &[Value::U64(u64::MAX)]), Ok(Outcome::Staged));
    let address = |record: &eden_logger::declared::Record<'_>| {
        let (_, Value::Bytes(data)) = record.arguments().nth(6).expect("binary slot") else {
            panic!("wrong type")
        };
        data.as_ptr() as usize
    };
    let original = address(&batch.records().next().expect("producer"));
    assert_ne!(original, bytes.as_ptr() as usize);
    bytes.fill(5);
    service.clear();
    batch.submit().expect("publish");
    sink.shutdown();
    std::thread::spawn(move || {
        let received = reader.recv().expect("drain");
        assert_eq!(
            received.resource().collect::<Vec<_>>(),
            [("service.name", Value::Text("café\0worker")), ("instance", Value::I64(-12))]
        );
        assert_eq!(received.scope().collect::<Vec<_>>(), [("sampled", Value::Bool(false))]);
        assert_eq!(
            (
                received.resource_schema_url(),
                received.scope_name(),
                received.scope_version(),
                received.scope_schema_url()
            ),
            ("r1", "io", "v1", "s1")
        );
        assert_eq!(address(&received.records().next().expect("reader")), original);
        let mut rows = received.records();
        assert_eq!(rows.len(), 3);
        for (expected, detail) in [("<missing>", Value::Missing), ("", Value::Text(""))] {
            let row = rows.next().expect("typed");
            assert_eq!(row.template(), Some(&EVENT));
            assert_eq!(row.raw(), None);
            assert_eq!((row.level, row.audience, row.flags), (INFO, INTERNAL, 0x1234));
            assert_eq!(row.timestamp_unix_nanos, 1_734_588_112_987_654_321);
            assert_eq!(row.observed_timestamp_unix_nanos, 1_734_588_112_987_654_399);
            assert_eq!((row.trace_id, row.span_id), (Some("4bf92f3577b34da6a3ce929d0e0e4736"), Some("00f067aa0ba902b7")));
            assert_eq!(row.labels().collect::<Vec<_>>(), [("app", "café\0worker"), ("zone", "")]);
            assert_eq!(
                row.attributes().collect::<Vec<_>>(),
                [
                    ("region", Value::Text("a")),
                    ("region", Value::Text("b")),
                    ("bytes", Value::Bytes(&[255, 0, 1]))
                ]
            );
            let args: Vec<_> = row.arguments().collect();
            assert_eq!(args[0], (&COUNT, Value::U64(7)));
            assert_eq!(args[1].1, Value::F64Bits((-0.0f64).to_bits()));
            assert_eq!(args[3].1, detail);
            assert_eq!(args[6].1, Value::Bytes(&[255, 0, 1]));
            assert_eq!(args[8].1, Value::F64Bits(nan));
            assert_eq!(
                row.to_string(),
                format!("read 0007 items in -0.00 ms \"愛\\\"\\n\\0\" / {expected} id=00beef ok=true bytes=ff0001 code=-008!NaN")
            );
        }
        assert_eq!(rows.next().expect("new").to_string(), "items: 18446744073709551615");
        assert_eq!(reader.recv().expect_err("closed"), Error::Closed);
    })
    .join()
    .expect("independent reader");
}

#[test]
fn registry_scopes_identical_definitions_and_refuses_rebinding() {
    let (sink, _reader) = Sink::new(Limits { templates: 1, ..LIMITS }).expect("reserve");
    let first = sink.register(&SMALL).expect("first");
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                let again = sink.register(&SMALL).expect("identical");
                assert!(std::ptr::eq(first.template(), again.template()));
                assert_eq!(
                    sink.register(&Template {
                        parameters: &[Parameter { unit: Some("bytes"), ..COUNT }],
                        ..SMALL
                    })
                    .expect_err("unit changed"),
                    Error::Conflict
                );
                assert_eq!(
                    sink.register(&Template { literals: &["other ", ""], ..SMALL }).expect_err("words changed"),
                    Error::Conflict
                );
                assert_eq!(
                    sink.register(&Template {
                        parameters: &[Parameter { render: Render::Hex(4), ..COUNT }],
                        ..SMALL
                    })
                    .expect_err("format changed"),
                    Error::Conflict
                );
            });
        }
    });
    assert_eq!(sink.register(&EVENT).expect_err("capacity"), Error::Full);
    assert_eq!(sink.register(&Template { literals: &[""], ..SMALL }).expect_err("arity"), Error::InvalidTemplate);
    assert_eq!(
        sink.register(&Template {
            parameters: &[COUNT, COUNT],
            literals: &["", "", ""],
            ..SMALL
        })
        .expect_err("names"),
        Error::InvalidTemplate
    );
    assert_eq!(
        sink.register(&Template {
            parameters: &[Parameter { render: Render::Quoted, ..COUNT }],
            ..SMALL
        })
        .expect_err("render"),
        Error::InvalidTemplate
    );
    let (other, _reader) = Sink::new(LIMITS).expect("other");
    let mut batch = other.batch(Source::default()).expect("batch");
    assert_eq!(batch.push(&first, Context::default(), &[Value::U64(1)]), Err(Error::ForeignTemplate));
}

#[test]
fn rejection_is_atomic_at_each_limit_and_raw_fallback_is_explicit() {
    let limits = Limits { records: 2, values: 1, batches: 1, bytes: 5, ..LIMITS };
    assert!(Sink::new(Limits { batches: 0, ..limits }).is_err());
    assert!(Sink::new(Limits { values: usize::MAX, ..limits }).is_err());
    let (sink, reader) = Sink::new(limits).expect("reserve");
    let handle = sink.register(&SMALL).expect("register");
    assert_eq!(sink.batch(Source { scope_name: "abcdef", ..Source::default() }).expect_err("source"), Error::Full);
    let mut batch = sink.batch(Source::default()).expect("recycled");
    let context = Context { trace_id: Some("id"), ..Context::default() };
    for invalid in [&[][..], &[Value::I64(-1)], &[Value::Missing], &[Value::U64(1), Value::U64(2)]] {
        assert_eq!(batch.push(&handle, context, invalid), Err(Error::InvalidArguments));
    }
    assert_eq!(batch.push_raw(INFO, INTERNAL, context, "large"), Err(Error::Full));
    assert_eq!(batch.push(&handle, context, &[Value::U64(7)]), Ok(Outcome::Staged));
    assert_eq!(batch.push(&handle, Context::default(), &[Value::U64(7)]), Err(Error::Full));
    assert_eq!(batch.push_raw(INFO, INTERNAL, Context::default(), "\0é"), Ok(Outcome::Staged));
    assert_eq!(batch.push_raw(INFO, INTERNAL, Context::default(), ""), Err(Error::Full));
    batch.submit().expect("publish");
    let received = reader.try_recv().expect("read");
    assert_eq!(received.records().map(|r| r.to_string()).collect::<Vec<_>>(), ["items: 0007", "\0é"]);
    assert_eq!(received.records().last().expect("raw").raw(), Some("\0é"));
}

#[test]
fn held_batches_remain_charged_and_shutdown_preserves_order_and_ownership() {
    let (sink, reader) = Sink::new(LIMITS).expect("reserve");
    let take = || sink.batch(Source::default());
    assert_eq!(reader.try_recv().expect_err("empty"), Error::Empty);
    let mut first = take().expect("first");
    let mut second = take().expect("second");
    assert_eq!(take().expect_err("producer leases"), Error::Full);
    for (batch, text) in [(&mut first, "first"), (&mut second, "second")] {
        assert_eq!(batch.push_raw(INFO, INTERNAL, Context::default(), text), Ok(Outcome::Staged));
    }
    first.submit().expect("first");
    second.submit().expect("second");
    assert_eq!(take().expect_err("queued"), Error::Full);
    let held = reader.recv().expect("receive");
    assert_eq!(take().expect_err("reader lease"), Error::Full);
    assert_eq!(held.records().next().expect("first").raw(), Some("first"));
    drop(held);
    let mut local = take().expect("recycled");
    assert_eq!(local.records().len(), 0);
    assert_eq!(local.push_raw(INFO, INTERNAL, Context::default(), "unsent"), Ok(Outcome::Staged));
    sink.shutdown();
    sink.shutdown();
    let (error, rejected) = local.submit().expect_err("no new submissions");
    assert_eq!(error, Error::Closed);
    assert_eq!(rejected.records().next().expect("unsent").raw(), Some("unsent"));
    assert_eq!(take().expect_err("closed"), Error::Closed);
    assert_eq!(sink.register(&EVENT).expect_err("closed"), Error::Closed);
    assert_eq!(reader.recv().expect("drain").records().next().expect("second").raw(), Some("second"));
    assert_eq!(reader.recv().expect_err("done"), Error::Closed);
}

#[derive(Default, Clone)]
struct Request;

impl RequestFields for Request {
    fn write_display(&self, _: &mut dyn FieldWriter) {}
    fn write_json(&self, w: &mut dyn FieldWriter) {
        w.write_u64("u", u64::MAX);
        w.write_i64("i", i64::MIN);
        w.write_bool("ok", true);
        w.write_str("tenant", "test");
        w.write_display("message", &format_args!("value {}", 42));
    }
    fn merge(&mut self, _: Self) {}
}

#[test]
fn ordinary_macro_still_dispatches_and_import_preserves_typed_fields() {
    init(WriterConfig { target: LogTarget::StructuredSink, ..WriterConfig::default() });
    let (sink, reader) = Sink::new(LIMITS).expect("reserve");
    let sink = Arc::new(sink);
    let callback = Arc::clone(&sink);
    let timestamp = Arc::new(Mutex::new(None));
    let captured = Arc::clone(&timestamp);
    let registration = register_sink::<Request, _>(move |log| {
        *captured.lock().expect("lock") = log.timestamp.timestamp_nanos_opt();
        let mut batch = callback.batch(Source::default()).expect("batch");
        batch.push_log(&log, 1234).expect("import");
        batch.submit().expect("publish");
    })
    .expect("install ordinary sink");
    let context = LogContext::<Request>::new().with_trace_id("trace").with_span_id("span").with_feature("api");
    log_info!(context, "raw {\0} 🦀", audience = LogAudience::Internal, detail = "a");
    drop(registration);
    let received = reader.try_recv().expect("ordinary");
    let row = received.records().next().expect("one");
    assert_eq!(row.raw(), Some("raw {\0} 🦀"));
    assert!(row.template().is_none());
    assert_eq!(row.arguments().len(), 0);
    assert_eq!(row.timestamp_unix_nanos, timestamp.lock().expect("lock").expect("clock") as u64);
    assert_eq!(row.observed_timestamp_unix_nanos, 1234);
    assert_eq!((row.trace_id, row.span_id), (Some("trace"), Some("span")));
    let attrs = row.attributes().collect::<Vec<_>>();
    for item in [
        ("eden.feature", Value::Text("api")),
        ("detail", Value::Text("a")),
        ("u", Value::U64(u64::MAX)),
        ("i", Value::I64(i64::MIN)),
        ("ok", Value::Bool(true)),
        ("tenant", Value::Text("test")),
        ("message", Value::Text("value 42")),
    ] {
        assert!(attrs.contains(&item), "{item:?}");
    }
    drop(reader);
    assert_eq!(sink.batch(Source::default()).expect_err("reader canceled"), Error::Closed);
}

#[test]
fn bounded_import_refuses_truncation_and_preserves_unsigned_clocks() {
    let (sink, _reader) = Sink::new(Limits { values: 8, bytes: 24, ..LIMITS }).expect("reserve");
    let mut batch = sink.batch(Source::default()).expect("batch");
    let log = eden_logger::EdenLog::new(INFO, "raw", &LogContext::<Request>::new(), INTERNAL);
    assert_eq!(batch.push_log(&log, 5), Err(Error::Full));
    assert_eq!(batch.records().len(), 0);
    let mut raw = eden_logger::EdenLog::new(INFO, "123456789012345678901234", &LogContext::empty(), INTERNAL);
    raw.timestamp = chrono::DateTime::from_timestamp(-1, 0).expect("before epoch");
    assert_eq!(batch.push_log(&raw, 0), Err(Error::InvalidTime));
    raw.timestamp = chrono::DateTime::from_timestamp(12_000_000_000, 123).expect("after 2262");
    batch.push_log(&raw, u64::MAX).expect("all capacity still available");
    let record = batch.records().next().expect("imported");
    assert_eq!(record.timestamp_unix_nanos, 12_000_000_000_000_000_123);
    assert_eq!(record.observed_timestamp_unix_nanos, u64::MAX);
}

#[test]
fn reader_wakes_on_drop_and_a_canceled_producer_returns_its_slot() {
    let (sink, reader) = Sink::new(Limits { batches: 1, ..LIMITS }).expect("reserve");
    let mut canceled = sink.batch(Source::default()).expect("first");
    assert_eq!(canceled.push_raw(INFO, INTERNAL, Context::default(), "discarded"), Ok(Outcome::Staged));
    drop(canceled);
    let next = sink.batch(Source::default()).expect("canceled batch returned");
    assert_eq!(next.records().len(), 0);
    let waiter = std::thread::spawn(move || reader.recv());
    drop(sink);
    assert_eq!(waiter.join().expect("join").expect_err("reader woke"), Error::Closed);
    assert_eq!(next.submit().expect_err("closed").0, Error::Closed);
}
