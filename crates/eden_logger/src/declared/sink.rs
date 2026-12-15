//! Ownership and lifecycle of a fixed set of batches.

use super::batch::{Batch, Storage};
use super::{Error, Source, Template};
use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, Weak};

/// Fixed storage reserved at construction. All three per-batch limits apply
/// to the combined source, context and message data.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// Maximum number of distinct static declarations.
    pub templates: usize,
    /// Total across producers, queued batches and batches held by the reader.
    pub batches: usize,
    /// Maximum number of records in each batch.
    pub records: usize,
    /// Slots for parameters (including missing values), labels and attributes.
    pub values: usize,
    /// Variable data including field names, text, IDs and binary payloads.
    pub bytes: usize,
}

impl Limits {
    /// Backing storage for the fixed queues, declarations and all batches.
    /// Excludes allocator overhead, synchronization objects, static definitions
    /// and caller-owned handles. Returns `None` on overflow.
    pub fn storage_bytes(self) -> Option<usize> {
        let per_batch = Storage::storage_bytes(self)?.checked_add(2 * size_of::<Box<Storage>>())?;
        self.batches.checked_mul(per_batch)?.checked_add(self.templates.checked_mul(size_of::<&Template>())?)
    }
}

#[derive(Default)]
struct State {
    closed: bool,
    free: VecDeque<Box<Storage>>,
    ready: VecDeque<Box<Storage>>,
}

pub(super) struct Pool {
    state: Mutex<State>,
    submitted: Condvar,
}

impl Pool {
    fn lock(&self) -> MutexGuard<'_, State> {
        // The critical section moves only preallocated buffers. User code,
        // validation and formatting always run outside this lock.
        self.state.lock().expect("declared batch pool poisoned")
    }

    fn close(&self) {
        let free = {
            let mut state = self.lock();
            state.closed = true;
            std::mem::take(&mut state.free)
        };
        self.submitted.notify_all();
        drop(free);
    }

    pub(super) fn recycle(&self, mut storage: Box<Storage>) {
        storage.clear();
        let mut state = self.lock();
        if !state.closed {
            state.free.push_back(storage);
        }
    }

    pub(super) fn submit(&self, storage: &mut Option<Box<Storage>>) -> Result<(), Error> {
        let mut state = self.lock();
        if state.closed {
            return Err(Error::Closed);
        }
        // Every producer already owns a slot. A full pool can still publish
        // all of its outstanding leases, without queue growth or waiting.
        state.ready.push_back(storage.take().expect("live batch"));
        drop(state);
        self.submitted.notify_one();
        Ok(())
    }
}

/// A validated declaration bound to a single sink. No lookup on emission.
#[derive(Debug, Clone)]
pub struct Registered {
    pub(super) template: &'static Template,
    pub(super) pool: Weak<Pool>,
}

impl Registered {
    /// Check both feature gates and the runtime filter before preparing inputs.
    pub fn enabled(&self) -> bool {
        super::enabled(self.template.level, self.template.audience)
    }

    /// The canonical, immutable declaration.
    pub fn template(&self) -> &'static Template {
        self.template
    }
}

/// A bounded destination. Share it via `Arc<Sink>` across producers.
pub struct Sink {
    pool: Arc<Pool>,
    templates: Mutex<Vec<&'static Template>>,
    limits: Limits,
}

impl Sink {
    /// Reserve every batch, including record, value and byte storage.
    pub fn new(limits: Limits) -> Result<(Self, Receiver), Error> {
        if limits.batches == 0 || limits.records == 0 || limits.storage_bytes().is_none_or(|n| n > isize::MAX as usize) {
            return Err(Error::InvalidCapacity);
        }
        let mut templates = Vec::new();
        templates.try_reserve_exact(limits.templates).map_err(|_| Error::InvalidCapacity)?;
        let mut state = State::default();
        state.free.try_reserve_exact(limits.batches).map_err(|_| Error::InvalidCapacity)?;
        state.ready.try_reserve_exact(limits.batches).map_err(|_| Error::InvalidCapacity)?;
        for _ in 0..limits.batches {
            state.free.push_back(Box::new(Storage::new(limits)?));
        }
        let pool = Arc::new(Pool { state: Mutex::new(state), submitted: Condvar::new() });
        let receiver = Receiver { pool: Arc::clone(&pool) };
        Ok((Self { pool, templates: Mutex::new(templates), limits }, receiver))
    }

    /// Register once at startup or as new templates appear. Identical
    /// registrations reuse the first definition, even at capacity.
    pub fn register(&self, template: &'static Template) -> Result<Registered, Error> {
        if template.parameters.len() > self.limits.values {
            return Err(Error::Full);
        }
        if !template.valid() {
            return Err(Error::InvalidTemplate);
        }
        let mut definitions = self.templates.lock().expect("declared template registry poisoned");
        if self.pool.lock().closed {
            return Err(Error::Closed);
        }
        let template = match definitions.iter().copied().find(|previous| previous.id == template.id) {
            Some(previous) if previous == template => previous,
            Some(_) => return Err(Error::Conflict),
            None if definitions.len() == self.limits.templates => return Err(Error::Full),
            None => {
                definitions.push(template);
                template
            }
        };
        Ok(Registered { template, pool: Arc::downgrade(&self.pool) })
    }

    /// Obtain a batch or return [`Error::Full`] immediately when none are free.
    /// The resource and scope are copied once into the batch.
    pub fn batch(&self, source: Source<'_>) -> Result<Batch, Error> {
        let mut state = self.pool.lock();
        if state.closed {
            return Err(Error::Closed);
        }
        let storage = state.free.pop_front().ok_or(Error::Full)?;
        drop(state);
        let mut batch = Batch::new(Arc::clone(&self.pool), storage);
        batch.set_source(source)?;
        Ok(batch)
    }

    /// Stop registration, acquisition and submission. Already submitted batches
    /// remain readable in FIFO order. Submit partial batches before closing.
    pub fn shutdown(&self) {
        self.pool.close();
    }
}

impl Drop for Sink {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Consumer end of a declared sink. Dropping it closes the sink and cancels
/// queued batches. Drop each received batch to return its storage.
pub struct Receiver {
    pool: Arc<Pool>,
}

impl Receiver {
    /// Wait for a submitted batch or for shutdown after the queue drains.
    pub fn recv(&self) -> Result<Batch, Error> {
        self.next(true)
    }

    /// Return [`Error::Empty`] if no batch is queued while the sink is open.
    pub fn try_recv(&self) -> Result<Batch, Error> {
        self.next(false)
    }

    fn next(&self, wait: bool) -> Result<Batch, Error> {
        let mut state = self.pool.lock();
        loop {
            if let Some(storage) = state.ready.pop_front() {
                return Ok(Batch::new(Arc::clone(&self.pool), storage));
            }
            if state.closed {
                return Err(Error::Closed);
            }
            if !wait {
                return Err(Error::Empty);
            }
            state = self.pool.submitted.wait(state).expect("declared batch pool poisoned");
        }
    }
}

impl Drop for Receiver {
    fn drop(&mut self) {
        self.pool.close();
        let canceled = std::mem::take(&mut self.pool.lock().ready);
        drop(canceled);
    }
}
