//! What each session is doing (pg_stat_activity), and which transaction
//! it runs (to attribute locks to sessions in pg_locks).

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU32, Ordering};

use parking_lot::Mutex;

use crate::interrupt::Interrupt;
use crate::stats::now_micros;
use crate::txn::TxnId;
use crate::types::TimestampMicros;

/// pg_stat_activity.state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackendState {
    Idle,
    Active,
    IdleInTransaction,
    IdleInTransactionAborted,
}

impl BackendState {
    pub fn name(self) -> &'static str {
        match self {
            BackendState::Idle => "idle",
            BackendState::Active => "active",
            BackendState::IdleInTransaction => "idle in transaction",
            BackendState::IdleInTransactionAborted => "idle in transaction (aborted)",
        }
    }

    /// The state after a statement, from the session's status byte.
    pub fn from_status(status: char) -> Self {
        match status {
            'T' => BackendState::IdleInTransaction,
            'E' => BackendState::IdleInTransactionAborted,
            _ => BackendState::Idle,
        }
    }
}

/// One session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackendInfo {
    pub pid: u32,
    pub user: String,
    pub database: String,
    pub application_name: String,
    /// Client address (`None` for sessions not opened over the network).
    pub client_addr: Option<String>,
    pub backend_start: TimestampMicros,
    pub xact_start: Option<TimestampMicros>,
    pub state: BackendState,
    /// The running or last statement.
    pub query: String,
    /// The session's most recent transaction.
    pub txn: Option<TxnId>,
}

/// All sessions.
#[derive(Debug)]
pub struct Activity {
    next_pid: AtomicU32,
    backends: Mutex<BTreeMap<u32, BackendInfo>>,
    /// Each session's cancel key and interrupt, for cancel requests.
    interrupts: Mutex<HashMap<u32, (i32, Interrupt)>>,
}

impl Default for Activity {
    fn default() -> Self {
        Self {
            next_pid: AtomicU32::new(1),
            backends: Mutex::new(BTreeMap::new()),
            interrupts: Mutex::new(HashMap::new()),
        }
    }
}

impl Activity {
    /// Registers a new session and returns its pid.
    pub fn register(&self, user: &str, database: &str) -> u32 {
        let pid = self.next_pid.fetch_add(1, Ordering::Relaxed);
        self.backends.lock().insert(
            pid,
            BackendInfo {
                pid,
                user: user.to_owned(),
                database: database.to_owned(),
                application_name: String::new(),
                client_addr: None,
                backend_start: now_micros(),
                xact_start: None,
                state: BackendState::Idle,
                query: String::new(),
                txn: None,
            },
        );
        pid
    }

    pub fn update(&self, pid: u32, f: impl FnOnce(&mut BackendInfo)) {
        if let Some(b) = self.backends.lock().get_mut(&pid) {
            f(b);
        }
    }

    pub fn remove(&self, pid: u32) {
        self.backends.lock().remove(&pid);
        self.interrupts.lock().remove(&pid);
    }

    /// Lets session `pid` be canceled through `interrupt`, by a cancel
    /// request that knows `key` (BackendKeyData).
    pub fn set_interrupt(&self, pid: u32, key: i32, interrupt: Interrupt) {
        self.interrupts.lock().insert(pid, (key, interrupt));
    }

    /// Session `pid`'s interrupt.
    pub fn interrupt(&self, pid: u32) -> Option<Interrupt> {
        self.interrupts.lock().get(&pid).map(|(_, i)| i.clone())
    }

    /// Session `pid`'s interrupt if `key` is its cancel key (compared in
    /// constant time).
    pub fn interrupt_with_key(&self, pid: u32, key: i32) -> Option<Interrupt> {
        let map = self.interrupts.lock();
        let (k, i) = map.get(&pid)?;
        let diff = k
            .to_ne_bytes()
            .iter()
            .zip(key.to_ne_bytes())
            .fold(0u8, |acc, (a, b)| acc | (a ^ b));
        (diff == 0).then(|| i.clone())
    }

    /// The user of session `pid`.
    pub fn user_of(&self, pid: u32) -> Option<String> {
        self.backends.lock().get(&pid).map(|b| b.user.clone())
    }

    /// All sessions, by pid.
    pub fn snapshot(&self) -> Vec<BackendInfo> {
        self.backends.lock().values().cloned().collect()
    }

    /// The session running transaction `txn`.
    pub fn pid_of(&self, txn: TxnId) -> Option<u32> {
        self.backends
            .lock()
            .values()
            .find(|b| b.txn == Some(txn))
            .map(|b| b.pid)
    }
}
