use std::{
    collections::{HashMap, VecDeque},
    fmt,
    time::{Duration, Instant},
};

use bytes::Bytes;

#[derive(Default)]
pub struct Storage(HashMap<Bytes, Entry>);

pub struct Entry {
    value: Value,
    expire_at: Option<Instant>,
}

pub enum Value {
    String(Bytes),
    List(VecDeque<Bytes>),
}

enum Side {
    Front,
    Back,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageError {
    WrongType,
    Closed,
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WrongType => {
                f.write_str("WRONGTYPE Operation against a key holding the wrong kind of value")
            }
            Self::Closed => f.write_str("ERR storage actor is not running"),
        }
    }
}

impl std::error::Error for StorageError {}

impl Storage {
    pub fn set(&mut self, key: Bytes, value: Bytes, expire_in: Option<Duration>) {
        self.0.insert(
            key,
            Entry {
                value: Value::String(value),
                expire_at: expire_in.and_then(|ttl| Instant::now().checked_add(ttl)),
            },
        );
    }

    pub fn get(&mut self, key: &[u8]) -> Result<Option<Bytes>, StorageError> {
        match self.live(key).map(|entry| &entry.value) {
            Some(Value::String(value)) => Ok(Some(value.clone())),
            Some(_) => Err(StorageError::WrongType),
            None => Ok(None),
        }
    }

    pub fn llen(&mut self, key: &[u8]) -> Result<usize, StorageError> {
        match self.live(key).map(|entry| &entry.value) {
            Some(Value::List(list)) => Ok(list.len()),
            Some(_) => Err(StorageError::WrongType),
            None => Ok(0),
        }
    }

    pub fn lrange(
        &mut self,
        key: &[u8],
        start: i64,
        stop: i64,
    ) -> Result<Vec<Bytes>, StorageError> {
        match self.live(key).map(|entry| &entry.value) {
            Some(Value::List(list)) => {
                let Some((start, stop)) = normalize_range(list.len(), start, stop) else {
                    return Ok(Vec::new());
                };
                Ok(list
                    .iter()
                    .skip(start)
                    .take(stop - start + 1)
                    .cloned()
                    .collect())
            }
            Some(_) => Err(StorageError::WrongType),
            None => Ok(Vec::new()),
        }
    }

    pub fn lpop(
        &mut self,
        key: &[u8],
        count: Option<usize>,
    ) -> Result<Option<Vec<Bytes>>, StorageError> {
        let (popped, empty) = match self.live_mut(key) {
            Some(Entry {
                value: Value::List(list),
                ..
            }) => {
                let count = count.unwrap_or(1).min(list.len());
                let popped: Vec<Bytes> = list.drain(..count).collect();
                (popped, list.is_empty())
            }
            Some(_) => return Err(StorageError::WrongType),
            None => return Ok(None),
        };

        if empty {
            self.0.remove(key);
        }
        Ok(Some(popped))
    }

    pub fn lpush(&mut self, key: Bytes, values: Vec<Bytes>) -> Result<usize, StorageError> {
        self.push(key, values, Side::Front)
    }

    pub fn rpush(&mut self, key: Bytes, values: Vec<Bytes>) -> Result<usize, StorageError> {
        self.push(key, values, Side::Back)
    }

    fn push(&mut self, key: Bytes, values: Vec<Bytes>, side: Side) -> Result<usize, StorageError> {
        match self.live_mut(&key) {
            Some(Entry {
                value: Value::List(list),
                ..
            }) => {
                push_values(list, values, side);
                Ok(list.len())
            }
            Some(_) => Err(StorageError::WrongType),
            None => {
                let mut list = VecDeque::with_capacity(values.len());
                push_values(&mut list, values, side);
                let len = list.len();
                self.0.insert(
                    key,
                    Entry {
                        value: Value::List(list),
                        expire_at: None,
                    },
                );
                Ok(len)
            }
        }
    }

    /// Look up a key, lazily removing it first if it has expired.
    fn live(&mut self, key: &[u8]) -> Option<&Entry> {
        self.remove_if_expired(key, Instant::now());
        self.0.get(key)
    }

    /// Mutable variant of [`Storage::live`].
    fn live_mut(&mut self, key: &[u8]) -> Option<&mut Entry> {
        self.remove_if_expired(key, Instant::now());
        self.0.get_mut(key)
    }

    fn remove_if_expired(&mut self, key: &[u8], now: Instant) {
        let expired = self
            .0
            .get(key)
            .is_some_and(|entry| entry.expire_at.is_some_and(|deadline| deadline <= now));

        if expired {
            self.0.remove(key);
        }
    }
}

fn push_values(list: &mut VecDeque<Bytes>, values: Vec<Bytes>, side: Side) {
    match side {
        Side::Front => {
            for value in values {
                list.push_front(value);
            }
        }
        Side::Back => list.extend(values),
    }
}

/// Convert Redis-style inclusive indices (which may be negative) into a
/// half-open-friendly `(start, stop)` pair, or `None` when the range is empty.
fn normalize_range(len: usize, start: i64, stop: i64) -> Option<(usize, usize)> {
    let len = i64::try_from(len).ok()?;
    let start = if start < 0 {
        start.saturating_add(len)
    } else {
        start
    }
    .max(0);
    let stop = if stop < 0 {
        stop.saturating_add(len)
    } else {
        stop
    }
    .min(len - 1);

    if start > stop {
        return None;
    }
    Some((usize::try_from(start).ok()?, usize::try_from(stop).ok()?))
}
