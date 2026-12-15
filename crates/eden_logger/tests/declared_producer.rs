//! Isolated producer allocation check. No I/O or reader work inside the sample.
#![cfg(all(feature = "declared", feature = "log-info", feature = "log-internal"))]

use eden_logger::declared::{Batch, Context, Kind, Limits, Outcome, Parameter, Render, Sink, Source, Template, Value};
use eden_logger::{LogAudience, LogLevel};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

struct Counting;

thread_local! {
    static SAMPLE: Cell<Option<(usize, usize)>> = const { Cell::new(None) };
}

// SAFETY: Each operation forwards the unmodified layout and pointer to System.
// The constant-initialized thread-local counter does not allocate or log.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        SAMPLE.with(|sample| {
            if let Some((n, bytes)) = sample.get() {
                sample.set(Some((n + 1, bytes + layout.size())));
            }
        });
        // SAFETY: The caller supplied a valid layout to GlobalAlloc.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: All allocations above use System with this layout.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn thread_cpu_ns() -> Option<u64> {
    // Linux schedstat reports elapsed execution time for this thread. Yield
    // before sampling so the scheduler can update its runtime accounting.
    std::thread::yield_now();
    std::fs::read_to_string("/proc/thread-self/schedstat").ok()?.split_whitespace().next()?.parse().ok()
}

fn measure(name: &str, run: impl FnOnce()) -> (usize, usize) {
    let start = thread_cpu_ns();
    SAMPLE.set(Some((0, 0)));
    run();
    let counts = SAMPLE.take().expect("active allocation count");
    let elapsed = start.and_then(|s| thread_cpu_ns()?.checked_sub(s));
    println!("{name} allocations={} requested_bytes={} thread_cpu_ns={elapsed:?}", counts.0, counts.1);
    counts
}

static EVENT: Template = Template {
    id: "read.v1",
    level: LogLevel::Info,
    audience: LogAudience::Internal,
    literals: &["read ", " bytes from ", ""],
    parameters: &[
        Parameter {
            name: "size",
            kind: Kind::U64,
            unit: Some("By"),
            missing: None,
            render: Render::Display,
        },
        Parameter {
            name: "path",
            kind: Kind::Text,
            unit: None,
            missing: None,
            render: Render::Display,
        },
    ],
};

#[test]
fn warm_recording_and_owned_handoff_do_not_allocate() {
    const N: usize = 16_384;
    let limits = Limits {
        templates: 1,
        batches: 1,
        records: N,
        values: 2 * N,
        bytes: 64 * N,
    };
    let (sink, reader) = Sink::new(limits).expect("bounded");
    let handle = sink.register(&EVENT).expect("register");
    let name = String::from("readme.txt");
    let text = Value::Text(&name);
    let stage_typed = |batch: &mut Batch| {
        for n in 0..N as u64 {
            let context = Context { timestamp_unix_nanos: n, ..Context::default() };
            assert_eq!(batch.push(&handle, context, &[Value::U64(n), text]), Ok(Outcome::Staged));
        }
    };
    let stage_raw = |batch: &mut Batch| {
        for n in 0..N as u64 {
            let context = Context { timestamp_unix_nanos: n, ..Context::default() };
            let message = format!("read {n} bytes from {name}");
            assert_eq!(batch.push_raw(EVENT.level, EVENT.audience, context, &message), Ok(Outcome::Staged));
        }
    };

    // Touch all rows, value slots and used byte pages for both paths before
    // sampling reuse. A single event would leave most of the buffers cold.
    let warm = |stage: &dyn Fn(&mut Batch)| {
        let mut batch = sink.batch(Source::default()).expect("warm");
        stage(&mut batch);
        batch.submit().expect("submit");
        drop(reader.recv().expect("returned"));
    };
    warm(&stage_typed);
    warm(&stage_raw);

    println!("events={N} backing_bytes={}", limits.storage_bytes().expect("size"));
    let mut declared = sink.batch(Source::default()).expect("reuse");
    let typed = measure("declared", || stage_typed(&mut declared));
    assert_eq!(typed, (0, 0));
    assert_eq!(measure("submit", || declared.submit().expect("publish")), (0, 0));
    let batch = reader.recv().expect("read");
    assert_eq!(batch.records().len(), N);
    for (n, record) in batch.records().enumerate() {
        assert_eq!(record.timestamp_unix_nanos, n as u64);
        assert_eq!(record.to_string(), format!("read {n} bytes from {name}"));
    }
    drop(batch);

    let mut raw = sink.batch(Source::default()).expect("returned");
    measure("format and stage raw", || stage_raw(&mut raw));
    assert_eq!(raw.records().len(), N);
    for (n, record) in raw.records().enumerate() {
        assert_eq!(record.raw(), Some(format!("read {n} bytes from {name}").as_str()));
    }
    eden_logger::init_from_value("off");
    assert!(!handle.enabled());
    assert_eq!(raw.push(&handle, Context::default(), &[]), Ok(Outcome::Filtered));
}
