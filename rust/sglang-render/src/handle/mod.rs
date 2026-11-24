//! Responders of lowered requests, waiting for their Respond stream.

pub(crate) mod model;

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use uuid::Uuid;

use model::{Entry, Pending};

pub(crate) struct Handles {
    entries: Mutex<HashMap<String, Entry>>,
    ttl: Duration,
    capacity: usize,
}

impl Handles {
    pub(crate) fn new(ttl: Duration, capacity: usize) -> Self {
        Self {
            entries: Mutex::default(),
            ttl,
            capacity,
        }
    }

    pub(crate) fn insert(&self, pending: Pending) -> Option<String> {
        let mut entries = self.lock();
        let now = Instant::now();
        if entries.len() >= self.capacity {
            entries.retain(|_, entry| entry.expires > now);
        }
        if entries.len() >= self.capacity {
            return None;
        }
        let handle = Uuid::new_v4().to_string();
        let expires = now + self.ttl;
        entries.insert(handle.clone(), Entry { pending, expires });
        Some(handle)
    }

    pub(crate) fn take(&self, handle: &str) -> Option<Pending> {
        self.lock()
            .remove(handle)
            .filter(|entry| entry.expires > Instant::now())
            .map(|entry| entry.pending)
    }

    pub(crate) fn sweep(&self) {
        let now = Instant::now();
        self.lock().retain(|_, entry| entry.expires > now);
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    /// A panic elsewhere leaves the map consistent: every update is one call.
    fn lock(&self) -> MutexGuard<'_, HashMap<String, Entry>> {
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
