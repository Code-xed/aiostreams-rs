use dashmap::DashMap;
use std::collections::HashMap;
use std::hash::Hash;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
struct CacheEntry<V> {
    value: V,
    expires_at: Instant,
    inserted_at: Instant,
}

/// Thread-safe bounded TTL cache backed by `DashMap`.
#[derive(Debug)]
pub struct BoundedCache<K, V>
where
    K: Eq + Hash + Clone,
    V: Clone,
{
    entries: DashMap<K, CacheEntry<V>>,
    max_size: usize,
}

impl<K, V> BoundedCache<K, V>
where
    K: Eq + Hash + Clone,
    V: Clone,
{
    pub fn new(max_size: usize) -> Self {
        Self {
            entries: DashMap::new(),
            max_size: max_size.max(1),
        }
    }

    pub fn get(&self, key: &K) -> Option<V> {
        let now = Instant::now();
        if let Some(entry) = self.entries.get(key) {
            if entry.expires_at > now {
                return Some(entry.value.clone());
            }
        }
        self.entries.remove_if(key, |_, v| v.expires_at <= now);
        None
    }

    pub fn set(&self, key: K, value: V, ttl_secs: u64) {
        if ttl_secs == 0 {
            return;
        }
        let now = Instant::now();
        if self.entries.len() >= self.max_size {
            self.evict_stale_or_oldest(now);
        }
        self.entries.insert(
            key,
            CacheEntry {
                value,
                expires_at: now + Duration::from_secs(ttl_secs),
                inserted_at: now,
            },
        );
    }

    pub fn remove(&self, key: &K) {
        self.entries.remove(key);
    }

    pub fn clear(&self) {
        self.entries.clear();
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn evict_stale_or_oldest(&self, now: Instant) {
        self.entries.retain(|_, v| v.expires_at > now);
        if self.entries.len() < self.max_size {
            return;
        }
        let to_remove = (self.max_size / 10).max(1);
        let mut candidates: Vec<(K, Instant)> = self
            .entries
            .iter()
            .map(|r| (r.key().clone(), r.value().inserted_at))
            .collect();
        candidates.sort_by_key(|(_, ts)| *ts);
        for (k, _) in candidates.into_iter().take(to_remove) {
            self.entries.remove(&k);
        }
    }
}

/// Disjoint Set Union (Union-Find) for transitive duplicate stream grouping.
#[derive(Debug, Default)]
pub struct Dsu {
    parent: HashMap<String, String>,
    rank: HashMap<String, usize>,
}

impl Dsu {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn make_set(&mut self, item: &str) {
        if !self.parent.contains_key(item) {
            self.parent.insert(item.to_string(), item.to_string());
            self.rank.insert(item.to_string(), 0);
        }
    }

    pub fn find(&mut self, item: &str) -> String {
        let p = self
            .parent
            .get(item)
            .cloned()
            .unwrap_or_else(|| item.to_string());
        if p == item {
            return p;
        }
        let root = self.find(&p);
        self.parent.insert(item.to_string(), root.clone());
        root
    }

    pub fn union(&mut self, a: &str, b: &str) {
        let ra = self.find(a);
        let rb = self.find(b);
        if ra == rb {
            return;
        }
        let rank_a = *self.rank.get(&ra).unwrap_or(&0);
        let rank_b = *self.rank.get(&rb).unwrap_or(&0);
        if rank_a < rank_b {
            self.parent.insert(ra, rb);
        } else if rank_a > rank_b {
            self.parent.insert(rb, ra);
        } else {
            self.parent.insert(rb, ra.clone());
            self.rank.insert(ra, rank_a + 1);
        }
    }
}
