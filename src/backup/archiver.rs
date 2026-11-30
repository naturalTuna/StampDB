//! The archiver (DESIGN r16): a background thread that copies complete WAL
//! segments into the archive, then lets checkpoints remove them.
//!
//! A segment is complete once the flushed WAL has passed its end. The
//! archive position is not stored: each pass looks at the local segments,
//! and segments the archive already has (with the full size) are skipped,
//! so a restart re-checks whatever is still in the data directory. The
//! WAL's removal floor stays at the first segment not yet archived.
//!
//! PostgreSQL runs archive_command for each segment marked `.ready`; here
//! the copy is built in (no shell command).

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use crate::server::log::log;
use crate::storage::AlignedBuf;
use crate::storage::backend::FileKey;
use crate::wal::{ArchiveDir, Engine};

/// How often the archiver looks for complete segments.
const POLL: Duration = Duration::from_millis(500);

#[derive(Debug, Default)]
struct Signal {
    stop: AtomicBool,
    lock: Mutex<()>,
    cv: Condvar,
}

/// The running archiver; [`Archiver::stop`] archives what is left and
/// ends it.
#[derive(Debug)]
pub struct Archiver {
    signal: Arc<Signal>,
    handle: Option<JoinHandle<()>>,
}

impl Archiver {
    /// Starts archiving into `archive`. `timeout` (archive_timeout) forces
    /// a segment switch when the current segment has had records for that
    /// long; zero disables it. The engine must have been started with
    /// `keep_wal` so that nothing was removed before the first pass.
    pub fn start(engine: &Arc<Engine>, archive: ArchiveDir, timeout: Duration) -> io::Result<Self> {
        let signal = Arc::new(Signal::default());
        let handle = {
            let (engine, signal) = (engine.clone(), signal.clone());
            std::thread::Builder::new()
                .name("archiver".into())
                .spawn(move || run(&engine, &archive, &signal, timeout))?
        };
        Ok(Self {
            signal,
            handle: Some(handle),
        })
    }

    /// Switches to a new segment so the last records are archived, does a
    /// final pass, and stops.
    pub fn stop(mut self) {
        self.halt();
    }

    fn halt(&mut self) {
        self.signal.stop.store(true, Ordering::SeqCst);
        {
            let _g = self.signal.lock.lock();
            self.signal.cv.notify_all();
        }
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for Archiver {
    fn drop(&mut self) {
        self.halt();
    }
}

fn run(engine: &Engine, archive: &ArchiveDir, signal: &Signal, timeout: Duration) {
    let mut since = Instant::now();
    let mut done = 0;
    loop {
        let stopping = {
            let mut g = signal.lock.lock();
            if !signal.stop.load(Ordering::SeqCst) {
                signal.cv.wait_for(&mut g, POLL);
            }
            signal.stop.load(Ordering::SeqCst)
        };
        let wal = engine.wal();
        let seg = wal.config().segment_size;
        let pending = !wal.insert_lsn().0.is_multiple_of(seg);
        let due = stopping || (!timeout.is_zero() && since.elapsed() >= timeout);
        if pending
            && due
            && let Err(e) = wal.switch_segment()
        {
            log(
                "WARNING",
                None,
                &format!("archiver: segment switch failed: {e}"),
            );
        }
        match archive_pass(engine, archive) {
            Ok(upto) => {
                if upto > done {
                    done = upto;
                    since = Instant::now();
                }
            }
            Err(e) => log("WARNING", None, &format!("archiver: {e}")),
        }
        if stopping {
            return;
        }
    }
}

/// Archives every complete local segment the archive lacks and raises the
/// removal floor past them. Returns the first segment not complete yet.
pub fn archive_pass(engine: &Engine, archive: &ArchiveDir) -> io::Result<u64> {
    let wal = engine.wal();
    let cfg = wal.config();
    let complete_below = wal.segno(wal.flushed_lsn());
    let backend = engine.backend();
    let mut segnos: Vec<u64> = backend
        .list()
        .map_err(io::Error::other)?
        .into_iter()
        .filter_map(|k| match k {
            FileKey::Wal { timeline, segno }
                if timeline == cfg.timeline && segno < complete_below =>
            {
                Some(segno)
            }
            _ => None,
        })
        .collect();
    segnos.sort_unstable();
    for segno in segnos {
        if archive.has(cfg.timeline, segno, cfg.segment_size)? {
            continue;
        }
        let mut buf = AlignedBuf::new(cfg.segment_size as usize).map_err(io::Error::other)?;
        let key = FileKey::Wal {
            timeline: cfg.timeline,
            segno,
        };
        let r = backend
            .read_at(key, 0, &mut buf)
            .map_err(io::Error::other)
            .and_then(|()| archive.put(cfg.timeline, segno, &buf));
        if let Err(e) = r {
            wal.set_floor(segno);
            return Err(io::Error::new(
                e.kind(),
                format!(
                    "could not archive {}: {e}",
                    FileKey::wal_name(cfg.timeline, segno)
                ),
            ));
        }
    }
    wal.set_floor(complete_below);
    Ok(complete_below)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::buffer::SingleModeFlush;
    use crate::storage::backend::{FenceToken, FixedFence, StorageBackend};
    use crate::storage::mem::MemBackend;
    use crate::storage::page::Lsn;
    use crate::wal::record::{Record, RmgrId};
    use crate::wal::{StartOptions, WalConfig, initdb};

    const SEG: u64 = 64 * 1024;
    const FENCE: FenceToken = FenceToken::new(1);

    fn engine() -> (Arc<MemBackend>, Arc<Engine>) {
        let cfg = WalConfig {
            timeline: 1,
            segment_size: SEG,
        };
        let mem = Arc::new(MemBackend::default());
        initdb(mem.clone(), Arc::new(FixedFence(FENCE)), cfg).unwrap();
        let e = Engine::start_with(
            mem.clone(),
            Arc::new(SingleModeFlush::new(FENCE)),
            cfg,
            64,
            StartOptions { keep_wal: true },
        )
        .unwrap();
        (mem, Arc::new(e))
    }

    fn fill(e: &Engine, bytes: usize) {
        for _ in 0..bytes / 1000 {
            let mut r = Record::new(RmgrId::Heap, 0);
            r.main = vec![1; 1000];
            e.wal().insert(&r).unwrap();
        }
        e.wal().flush_all();
    }

    fn local_segments(mem: &MemBackend) -> Vec<u64> {
        mem.list()
            .unwrap()
            .into_iter()
            .filter_map(|k| match k {
                FileKey::Wal { segno, .. } => Some(segno),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn segments_stay_until_archived() {
        let t = tempfile::tempdir().unwrap();
        let archive = ArchiveDir::open(t.path()).unwrap();
        let (mem, e) = engine();
        fill(&e, 3 * SEG as usize);
        e.checkpoint().unwrap();
        assert_eq!(local_segments(&mem), [0, 1, 2, 3], "kept for the archiver");
        assert_eq!(archive_pass(&e, &archive).unwrap(), 3);
        for segno in 0..3 {
            assert!(archive.has(1, segno, SEG).unwrap());
        }
        assert!(!archive.has(1, 3, SEG).unwrap(), "incomplete");
        e.checkpoint().unwrap();
        assert_eq!(local_segments(&mem), [3]);
        // A second pass has nothing new to do.
        assert_eq!(archive_pass(&e, &archive).unwrap(), 3);
    }

    #[test]
    fn stop_switches_and_archives_the_last_segment() {
        let t = tempfile::tempdir().unwrap();
        let archive = ArchiveDir::open(t.path()).unwrap();
        let (_mem, e) = engine();
        fill(&e, 5000);
        let a = Archiver::start(&e, archive.clone(), Duration::ZERO).unwrap();
        a.stop();
        assert!(archive.has(1, 0, SEG).unwrap());
        assert_eq!(e.wal().insert_lsn(), Lsn(SEG));
    }

    #[test]
    fn timeout_switches_segments() {
        let t = tempfile::tempdir().unwrap();
        let archive = ArchiveDir::open(t.path()).unwrap();
        let (_mem, e) = engine();
        let a = Archiver::start(&e, archive.clone(), Duration::from_millis(100)).unwrap();
        fill(&e, 3000);
        let deadline = Instant::now() + Duration::from_secs(10);
        while !archive.has(1, 0, SEG).unwrap() {
            assert!(Instant::now() < deadline, "segment archived by timeout");
            std::thread::sleep(Duration::from_millis(20));
        }
        drop(a);
    }
}
