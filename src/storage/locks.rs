//! In-process locks, one for each key. One process owns the data directory
//! (ADR 1, point 3), so they need nothing on disk.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, Mutex};

use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

use super::unpoisoned;

type Held<K> = Arc<Mutex<HashMap<K, Arc<AsyncMutex<()>>>>>;

#[derive(Debug)]
pub struct Locks<K> {
    held: Held<K>,
}

impl<K> Default for Locks<K> {
    fn default() -> Self {
        Self {
            held: Arc::default(),
        }
    }
}

impl<K: Eq + Hash + Clone> Locks<K> {
    pub async fn lock(&self, key: K) -> Guard<K> {
        let mutex = Arc::clone(unpoisoned(&self.held).entry(key.clone()).or_default());
        let guard = mutex.lock_owned().await;
        Guard {
            held: Arc::clone(&self.held),
            key,
            mutex: Some(guard),
        }
    }

    /// `None` if the key is locked.
    pub fn try_lock(&self, key: K) -> Option<Guard<K>> {
        let mutex = Arc::clone(unpoisoned(&self.held).entry(key.clone()).or_default());
        let guard = Guard {
            held: Arc::clone(&self.held),
            key,
            mutex: mutex.try_lock_owned().ok(),
        };
        // Dropped without the mutex, it removes the entry if nobody holds it.
        guard.mutex.is_some().then_some(guard)
    }
}

/// Removes the key's entry when nobody else holds or waits for it, so that the
/// map does not grow with every key ever locked.
#[derive(Debug)]
pub struct Guard<K: Eq + Hash> {
    held: Held<K>,
    key: K,
    mutex: Option<OwnedMutexGuard<()>>,
}

impl<K: Eq + Hash> Drop for Guard<K> {
    fn drop(&mut self) {
        drop(self.mutex.take());
        let mut held = unpoisoned(&self.held);
        // Entries are cloned only while the map is locked.
        if held
            .get(&self.key)
            .is_some_and(|mutex| Arc::strong_count(mutex) == 1)
        {
            held.remove(&self.key);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::time::timeout;

    use super::*;

    #[tokio::test]
    async fn excludes_per_key_and_forgets_released_keys() {
        let locks = Locks::default();
        let a = locks.lock("a").await;
        let other_key = timeout(Duration::ZERO, locks.lock("b")).await;
        assert!(other_key.is_ok(), "b waited for a");
        drop(other_key);
        let same_key = timeout(Duration::from_millis(10), locks.lock("a")).await;
        assert!(same_key.is_err(), "a locked twice");

        drop(a);
        assert!(unpoisoned(&locks.held).is_empty());
        drop(
            timeout(Duration::ZERO, locks.lock("a"))
                .await
                .expect("a free"),
        );
        assert!(unpoisoned(&locks.held).is_empty());
    }

    #[tokio::test]
    async fn try_lock_fails_while_the_key_is_held() {
        let locks = Locks::default();
        let a = locks.lock("a").await;
        assert!(locks.try_lock("a").is_none());
        assert!(locks.try_lock("b").is_some());
        drop(a);
        assert!(unpoisoned(&locks.held).is_empty());
        let a = locks.try_lock("a");
        assert!(a.is_some());
        drop(a);
        assert!(unpoisoned(&locks.held).is_empty());
    }
}
