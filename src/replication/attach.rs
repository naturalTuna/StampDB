//! A reader node's connection to the writer (DESIGN: writer/reader
//! coordination).
//!
//! The reader reads the WAL from the shared storage, so nothing is
//! streamed here. The connection tells the reader how far the writer has
//! flushed ([`Reader::notify_flushed`]), and tells the writer how far the
//! reader has taken the WAL in and from where it still needs it: the
//! writer keeps those WAL segments while the reader is connected, and
//! (step 20) holds back page writes the reader is not ready for.
//!
//! A reader works without the connection (it looks at the WAL by itself),
//! but then nothing keeps the writer from removing segments it needs, and
//! nothing holds its page writes back: the reader is safe to read from
//! only while attached, once it has replayed up to the writer's flushed
//! position at the time it attached ([`Reader::is_safe`]).
//!
//! A reader the writer has excluded (it fell too far behind) is treated
//! like one that was disconnected: it attaches again once it has caught
//! up with the WAL it knows of. The writer's notice of the exclusion may
//! not arrive (the connection is closed right after it); the reader then
//! sees a broken connection, which comes to the same. If the writer has removed WAL the reader
//! still needs, the reader cannot go on: the link fails
//! ([`ReaderLink::failed`]) and the node has to be started again.

use std::io;
use std::net::{Shutdown, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use super::auth;
use super::protocol::{Msg, ProtoError, read_msg, write_msg};
use super::receiver::{ReceiverConfig, RecvError, connect};
use super::sender::{EXCLUDED, REMOVED};
use crate::reader::Reader;
use crate::server::log::log;
use crate::storage::page::Lsn;
use crate::txn::Xid;

/// How often the reader's positions are looked at for a report.
const REPORT: Duration = Duration::from_millis(10);
/// Longest wait for the rest of a message once its start has arrived,
/// and for the authentication, when no timeout is configured.
const MESSAGE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Default)]
struct Shared {
    stop: AtomicBool,
    connected: AtomicBool,
    /// Which of the writer addresses the next connection tries first.
    turn: AtomicUsize,
    /// The current connection, to wake a blocked read at stop.
    stream: Mutex<Option<TcpStream>>,
    /// Wakes the retry pause at stop.
    pause: Mutex<()>,
    pause_cv: Condvar,
    /// Why the link gave up for good.
    failed: Mutex<Option<String>>,
}

/// The running connection of a reader to its writer.
#[derive(Debug)]
pub struct ReaderLink {
    shared: Arc<Shared>,
    handle: Option<JoinHandle<()>>,
}

impl ReaderLink {
    /// Connects `reader` to the writer at `cfg.primary`, again whenever
    /// the connection breaks.
    pub fn start(reader: Arc<Reader>, cfg: ReceiverConfig) -> io::Result<Self> {
        let shared = Arc::new(Shared::default());
        let handle = {
            let shared = shared.clone();
            std::thread::Builder::new()
                .name("reader-link".into())
                .spawn(move || run(&reader, &cfg, &shared))?
        };
        Ok(Self {
            shared,
            handle: Some(handle),
        })
    }

    /// Whether the writer is answering now.
    pub fn connected(&self) -> bool {
        self.shared.connected.load(Ordering::SeqCst)
    }

    /// Why the link gave up, if it did: the writer no longer has the WAL
    /// the reader needs. The reader has to start over.
    pub fn failed(&self) -> Option<String> {
        self.shared.failed.lock().clone()
    }

    /// Disconnects and ends the link.
    pub fn stop(mut self) {
        self.halt();
    }

    fn halt(&mut self) {
        self.shared.stop.store(true, Ordering::SeqCst);
        if let Some(s) = self.shared.stream.lock().as_ref() {
            let _ = s.shutdown(Shutdown::Both);
        }
        {
            let _g = self.shared.pause.lock();
            self.shared.pause_cv.notify_all();
        }
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for ReaderLink {
    fn drop(&mut self) {
        self.halt();
    }
}

fn run(reader: &Reader, cfg: &ReceiverConfig, shared: &Shared) {
    let mut last_error = None;
    while !shared.stop.load(Ordering::SeqCst) {
        let r = session(reader, cfg, shared);
        // The next attempt starts with the next address.
        shared.turn.fetch_add(1, Ordering::SeqCst);
        shared.connected.store(false, Ordering::SeqCst);
        reader.detached();
        *shared.stream.lock() = None;
        if shared.stop.load(Ordering::SeqCst) {
            return;
        }
        if let Err(RecvError::Proto(ProtoError::Remote(m))) = &r {
            if m.ends_with(REMOVED) {
                log(
                    "FATAL",
                    None,
                    &format!(
                        "the writer no longer has the WAL this reader needs ({m}): \
                         the reader must be started again"
                    ),
                );
                *shared.failed.lock() = Some(m.clone());
                return;
            }
            if m == EXCLUDED {
                log(
                    "WARNING",
                    None,
                    "the writer excluded this reader (it fell too far behind): \
                     attaching again after catching up",
                );
                catch_up(reader, shared);
                last_error = None;
                continue;
            }
        }
        // Logged once per distinct failure, not on every retry.
        let msg = match r {
            Ok(()) => "the writer closed the connection".to_owned(),
            Err(e) => e.to_string(),
        };
        if last_error.as_ref() != Some(&msg) {
            log(
                "LOG",
                None,
                &format!("reader link: {msg}; retrying every {:?}", cfg.retry),
            );
            last_error = Some(msg);
        }
        let mut g = shared.pause.lock();
        if !shared.stop.load(Ordering::SeqCst) {
            shared.pause_cv.wait_for(&mut g, cfg.retry);
        }
    }
}

/// Waits until an excluded reader has taken in the WAL it was told of:
/// attaching while far behind would only get it excluded again.
fn catch_up(reader: &Reader, shared: &Shared) {
    let target = reader.flushed();
    while !shared.stop.load(Ordering::SeqCst) && reader.error().is_none() {
        if reader.wait_replayed(target, Duration::from_millis(100)) >= target {
            break;
        }
    }
}

/// Whether a read ended because its timeout elapsed.
fn timed_out(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
    )
}

/// Fails if the writer at `primary`, of `epoch`, is older than the newest
/// writer the reader's WAL shows.
fn stale_writer(reader: &Reader, primary: &str, epoch: u64) -> Result<(), RecvError> {
    let newest = reader.writer_epoch();
    if epoch < newest {
        return Err(RecvError::Other(format!(
            "the writer at {primary} is of epoch {epoch}, but the WAL is written by the writer \
             of epoch {newest}"
        )));
    }
    Ok(())
}

/// One connection: reports until it breaks.
fn session(reader: &Reader, cfg: &ReceiverConfig, shared: &Shared) -> Result<(), RecvError> {
    let (mut s, primary) = connect(cfg, &shared.turn)?;
    s.set_nodelay(true)?;
    *shared.stream.lock() = Some(s.try_clone()?);
    if shared.stop.load(Ordering::SeqCst) {
        return Ok(());
    }
    let whole = if cfg.timeout.is_zero() {
        MESSAGE_TIMEOUT
    } else {
        cfg.timeout
    };
    s.set_read_timeout(Some(whole))?;
    auth::connect(&mut s, &cfg.secret)?;
    write_msg(
        &mut s,
        &Msg::Attach {
            timeline: reader.timeline(),
            needed: reader.needed(),
            name: cfg.name.clone(),
        },
    )?;
    let mut heard = Instant::now();
    let mut reported: Option<(Lsn, Lsn, Xid)> = None;
    let mut safe = false;
    // The epoch of the writer at the other end, once it has said so.
    let mut writer_epoch = 0;
    loop {
        // Wait for the start of a message only briefly, so that progress
        // is reported between the writer's messages; a message that has
        // started is read whole.
        s.set_read_timeout(Some(REPORT))?;
        let mut answer = false;
        match s.peek(&mut [0u8; 1]) {
            Ok(0) => return Ok(()),
            Ok(_) => {
                s.set_read_timeout(Some(whole))?;
                match read_msg(&mut s)? {
                    Msg::Keepalive { flushed, epoch } => {
                        // Before its position counts for anything: a
                        // writer of a past epoch (frozen while another
                        // node took over, and awake again until its
                        // next write aborts it) knows nothing of what
                        // the new writer has put on the disk.
                        stale_writer(reader, &primary, epoch)?;
                        writer_epoch = epoch;
                        if !shared.connected.swap(true, Ordering::SeqCst) {
                            // The writer joined the reader to its flush
                            // constraint before it read this position.
                            reader.attached(flushed);
                            log(
                                "LOG",
                                None,
                                &format!(
                                    "reader attached to the writer at {} on timeline {}",
                                    primary,
                                    reader.timeline()
                                ),
                            );
                        }
                        reader.notify_flushed(flushed);
                        heard = Instant::now();
                        // Every keepalive is answered: the writer
                        // disconnects a silent reader.
                        answer = true;
                    }
                    Msg::Error { message } => return Err(ProtoError::Remote(message).into()),
                    other => return Err(ProtoError::Unexpected(other.tag_char()).into()),
                }
            }
            Err(e) if timed_out(&e) => {
                if !cfg.timeout.is_zero() && heard.elapsed() > cfg.timeout {
                    return Err(RecvError::Other(
                        "terminating the reader link due to timeout".into(),
                    ));
                }
            }
            // A signal (SIGCONT after a stop, for one) ends the wait.
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e.into()),
        }
        // The WAL may show a newer writer at any time, not only when
        // this one sends something.
        if shared.connected.load(Ordering::SeqCst) {
            stale_writer(reader, &primary, writer_epoch)?;
        }
        if let Some(e) = reader.error() {
            let _ = write_msg(
                &mut s,
                &Msg::Error {
                    message: format!("reader replay failed: {e}"),
                },
            );
            return Err(RecvError::Other(format!("reader replay failed: {e}")));
        }
        if !safe && reader.is_safe() {
            safe = true;
            log(
                "LOG",
                None,
                &format!(
                    "reader is consistent with the writer's disk at {}",
                    reader.replayed()
                ),
            );
        }
        // Nothing is reported before the writer's first message: the
        // writer takes the first report as the sign that the reader knows
        // its safe point, and logs the running transactions behind it.
        if !shared.connected.load(Ordering::SeqCst) {
            continue;
        }
        // The xmin is read before any snapshot taken later, whose xmin
        // cannot be older: the writer never holds a newer one than the
        // reader's snapshots have.
        let xmin = reader.txn().known().oldest_xmin().unwrap_or(Xid::INVALID);
        let now = (reader.needed(), reader.replayed(), xmin);
        if answer || reported != Some(now) {
            write_msg(
                &mut s,
                &Msg::Feedback {
                    flushed: now.0,
                    replayed: now.1,
                    xmin: now.2,
                },
            )?;
            reported = Some(now);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::heap::HeapFile;
    use crate::access::tuple::{TupleDesc, form_tuple};
    use crate::buffer::SingleModeFlush;
    use crate::replication::sender::{SenderConfig, SenderStatus, WalSenders};
    use crate::storage::backend::{FenceToken, FileKey, FixedFence, RelFileId, StorageBackend};
    use crate::storage::mem::MemBackend;
    use crate::txn::{CommandId, TransactionManager};
    use crate::types::{DataType, Value};
    use crate::wal::{Engine, SyncMode, WalConfig, initdb};

    const FENCE: FenceToken = FenceToken::new(1);
    const HEAP: RelFileId = RelFileId(100);
    const SEG: u64 = 64 * 1024;
    const SECRET: &[u8] = b"0123456789abcdef";

    fn cfg() -> WalConfig {
        WalConfig {
            timeline: 1,
            segment_size: SEG,
        }
    }

    fn writer() -> (Arc<MemBackend>, Arc<Engine>) {
        let mem = Arc::new(MemBackend::default());
        initdb(mem.clone(), Arc::new(FixedFence(FENCE)), cfg()).unwrap();
        let e = Engine::start(
            mem.clone(),
            Arc::new(SingleModeFlush::new(FENCE)),
            cfg(),
            256,
        )
        .unwrap();
        e.create_relation(HEAP).unwrap();
        e.wal().flush_all();
        (mem, Arc::new(e))
    }

    fn insert(e: &Engine, n: i64) -> Lsn {
        let desc = TupleDesc::new(vec![DataType::Int8, DataType::Text]).unwrap();
        let heap = HeapFile::open(HEAP, e.pool().clone()).unwrap();
        for i in 0..n {
            let t = form_tuple(
                &desc,
                &[Value::Int8(i), Value::Text("w".repeat(300))],
                Xid(7),
                CommandId(0),
            )
            .unwrap();
            heap.insert(&t).unwrap();
        }
        e.wal().flush_all();
        e.wal().flushed_lsn()
    }

    fn senders(e: &Arc<Engine>) -> WalSenders {
        WalSenders::start(
            e,
            SenderConfig {
                addrs: vec!["127.0.0.1:0".parse().unwrap()],
                secret: SECRET.to_vec(),
                max_senders: 2,
                allowed: Vec::new(),
                timeout: Duration::from_secs(5),
                keepalive: Duration::from_millis(100),
            },
        )
        .unwrap()
    }

    fn link(r: &Arc<Reader>, ws: &WalSenders) -> ReaderLink {
        ReaderLink::start(
            r.clone(),
            ReceiverConfig {
                primary: ws.local_addrs()[0].to_string(),
                secret: SECRET.to_vec(),
                name: "r1".into(),
                retry: Duration::from_millis(50),
                timeout: Duration::from_secs(5),
            },
        )
        .unwrap()
    }

    fn wait_until(what: &str, mut f: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !f() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn rows(r: &Reader) -> usize {
        let heap = HeapFile::open(HEAP, r.pool().clone()).unwrap();
        heap.scan().unwrap().count()
    }

    fn status(ws: &WalSenders) -> Option<SenderStatus> {
        ws.status().into_iter().find(|s| s.streaming)
    }

    fn segments(mem: &MemBackend) -> Vec<u64> {
        let mut v: Vec<u64> = mem
            .list()
            .unwrap()
            .into_iter()
            .filter_map(|k| match k {
                FileKey::Wal { segno, .. } => Some(segno),
                _ => None,
            })
            .collect();
        v.sort_unstable();
        v
    }

    #[test]
    fn an_attached_reader_reports_its_progress_and_is_never_synchronous() {
        let (mem, e) = writer();
        e.wal()
            .sync_rep()
            .configure(SyncMode::Sync, Duration::from_secs(10));
        let ws = senders(&e);
        let r = Arc::new(Reader::start(mem.clone(), cfg(), 64).unwrap());
        let l = link(&r, &ws);
        wait_until("the reader to attach", || l.connected());

        let end = insert(&e, 200);
        wait_until("the writer to see the reader's replay", || {
            status(&ws).is_some_and(|s| s.replayed == end)
        });
        let s = status(&ws).unwrap();
        assert!(s.reader);
        assert_eq!((s.name.as_str(), s.sent, s.flushed), ("r1", end, end));
        // A reader stores no WAL: commits do not wait for it.
        assert!(!s.sync);
        assert!(e.wal().sync_rep().sync_standbys().is_empty());
        assert_eq!(rows(&r), 200);

        // The link comes back after the writer's senders restart.
        ws.stop();
        wait_until("the link to notice", || !l.connected());
        l.stop();
        assert_eq!(r.error(), None);
    }

    #[test]
    fn the_writer_keeps_the_segments_a_reader_needs() {
        let (mem, e) = writer();
        let ws = senders(&e);
        let r = Arc::new(Reader::start(mem.clone(), cfg(), 64).unwrap());
        let needed = r.needed();
        let l = link(&r, &ws);
        wait_until("the reader to attach", || l.connected());

        // Several segments of WAL, none checkpointed: the reader's index
        // names records in all of them.
        let end = insert(&e, 600);
        assert!(e.wal().segno(end) >= 3);
        wait_until("replay", || r.replayed() == end);
        assert_eq!(r.needed(), needed);

        // The checkpoint would remove them; the reader's hold keeps the
        // ones it has not let go of. It lets go when it has taken in the
        // checkpoint record (trim), and reports that.
        let redo = e.checkpoint().unwrap();
        wait_until("the trim", || r.needed() == redo);
        wait_until("the report of it", || {
            // The hold follows the report: the next checkpoint removes
            // everything before the reader's trim point.
            insert(&e, 1);
            e.checkpoint().unwrap();
            segments(&mem).first() >= Some(&e.wal().segno(redo))
        });
        let end = e.wal().flushed_lsn();
        wait_until("replay", || r.replayed() == end);
        assert!(rows(&r) > 600);
        assert_eq!(r.error(), None);
        l.stop();
    }

    #[test]
    fn a_reader_on_another_timeline_or_too_far_behind_is_refused() {
        let (_mem, e) = writer();
        let ws = senders(&e);
        let attach = |timeline: u32, needed: Lsn| -> String {
            let mut s = TcpStream::connect(ws.local_addrs()[0]).unwrap();
            s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
            auth::connect(&mut s, SECRET).unwrap();
            write_msg(
                &mut s,
                &Msg::Attach {
                    timeline,
                    needed,
                    name: "r1".into(),
                },
            )
            .unwrap();
            match read_msg(&mut s).unwrap() {
                Msg::Error { message } => message,
                other => format!("{other:?}"),
            }
        };
        let start = e.control_data().redo;
        assert_eq!(
            attach(2, start),
            "reader is on timeline 2, this server on timeline 1"
        );
        // The WAL moves on and its first segment is removed.
        insert(&e, 600);
        e.checkpoint().unwrap();
        assert_eq!(
            attach(1, start),
            "requested WAL segment 0 has already been removed"
        );
        // From the current redo point it is welcome.
        let ok = attach(1, e.control_data().redo);
        assert!(ok.starts_with("Keepalive"), "{ok}");
    }

    /// A writer with a pool of `frames` pages.
    fn small_writer(frames: usize) -> (Arc<MemBackend>, Arc<Engine>) {
        let mem = Arc::new(MemBackend::default());
        initdb(mem.clone(), Arc::new(FixedFence(FENCE)), cfg()).unwrap();
        let e = Engine::start(
            mem.clone(),
            Arc::new(SingleModeFlush::new(FENCE)),
            cfg(),
            frames,
        )
        .unwrap();
        e.create_relation(HEAP).unwrap();
        e.wal().flush_all();
        (mem, Arc::new(e))
    }

    /// The highest page LSN in the heap file on disk.
    fn max_disk_lsn(mem: &Arc<MemBackend>) -> Lsn {
        use crate::storage::disk::DiskManager;
        use crate::storage::page::{BlockNumber, PAGE_SIZE, page_lsn};
        let disk = DiskManager::new(mem.clone());
        let mut buf = crate::storage::AlignedBuf::new(PAGE_SIZE).unwrap();
        (0..disk.nblocks(HEAP).unwrap())
            .map(|b| {
                disk.read_page(HEAP, BlockNumber(b), &mut buf).unwrap();
                page_lsn(&buf)
            })
            .max()
            .unwrap_or(Lsn(0))
    }

    #[test]
    fn no_page_newer_than_a_readers_replay_reaches_the_disk() {
        // 16 frames: the inserts below need to evict dirty pages.
        let (mem, e) = small_writer(16);
        let readers = e.wal().readers();
        readers.configure(Duration::from_millis(600), 0);
        // A reader that attached at `at` and replays nothing more.
        let at = e.wal().flushed_lsn();
        readers.join(77, "stuck", at);

        let w = {
            let e = e.clone();
            std::thread::spawn(move || insert(&e, 400))
        };
        std::thread::sleep(Duration::from_millis(250));
        // The writer is waiting for the reader: nothing past its replay
        // position is on disk, however much the writer has logged.
        assert!(!w.is_finished());
        assert!(e.wal().insert_lsn() > at);
        assert!(max_disk_lsn(&mem) <= at);
        assert!(!readers.is_excluded(77));

        // The reader does not move: it is excluded and the writer goes
        // on without it.
        let end = w.join().unwrap();
        assert!(readers.is_excluded(77));
        assert_eq!(readers.count(), 0);
        assert!(max_disk_lsn(&mem) > at);
        e.checkpoint().unwrap();
        assert!(end > at);
    }

    #[test]
    fn a_checkpoint_waits_for_the_readers() {
        let (_mem, e) = small_writer(256);
        let readers = e.wal().readers();
        readers.join(77, "slow", e.wal().flushed_lsn());
        insert(&e, 50);
        let t = {
            let e = e.clone();
            std::thread::spawn(move || {
                // Replays in steps, a little behind the writer.
                for _ in 0..40 {
                    std::thread::sleep(Duration::from_millis(25));
                    let flushed = e.wal().flushed_lsn();
                    e.wal().readers().report(77, flushed, flushed);
                }
            })
        };
        let start = Instant::now();
        e.checkpoint().unwrap();
        assert!(start.elapsed() >= Duration::from_millis(20));
        assert!(!readers.is_excluded(77));
        t.join().unwrap();
    }

    #[test]
    fn an_attached_reader_never_reads_a_page_from_its_future() {
        let (mem, e) = small_writer(16);
        let ws = senders(&e);
        let r = Arc::new(Reader::start(mem.clone(), cfg(), 16).unwrap());
        let l = link(&r, &ws);
        wait_until("the reader to attach", || e.wal().readers().count() == 1);

        let done = Arc::new(AtomicBool::new(false));
        let w = {
            let (e, done) = (e.clone(), done.clone());
            std::thread::spawn(move || {
                for _ in 0..8 {
                    insert(&e, 150);
                    e.checkpoint().unwrap();
                }
                done.store(true, Ordering::SeqCst);
            })
        };
        // Scans with a small pool: pages come from disk again and again
        // while the writer evicts and checkpoints.
        let mut scans = 0;
        while !done.load(Ordering::SeqCst) {
            rows(&r);
            scans += 1;
        }
        w.join().unwrap();
        assert!(scans > 0);
        let end = e.wal().flushed_lsn();
        wait_until("replay", || r.replayed() == end);
        assert_eq!(rows(&r), 1200);
        assert_eq!(r.future_reads(), 0);
        // The reader kept up: it was not excluded.
        assert_eq!(e.wal().readers().count(), 1);
        assert_eq!(r.error(), None);
        l.stop();
    }

    #[test]
    fn a_reader_is_safe_once_it_has_replayed_to_the_writers_flush_at_attach() {
        let (mem, e) = writer();
        let r = Arc::new(Reader::start(mem.clone(), cfg(), 64).unwrap());
        // Not attached: the writer writes pages without regard to it.
        assert_eq!(r.safe_point(), None);
        assert!(!r.is_safe());

        let before = insert(&e, 100);
        let ws = senders(&e);
        let l = link(&r, &ws);
        wait_until("the reader to attach", || l.connected());
        let point = r.safe_point().unwrap();
        assert!(point >= before);
        assert!(point <= e.wal().flushed_lsn());
        wait_until("the safe point", || r.is_safe());
        assert!(r.replayed() >= point);

        // Disconnected, it is not safe any more; attached again, it is.
        ws.stop();
        wait_until("the link to notice", || !l.connected());
        assert!(!r.is_safe());
        let ws = senders(&e);
        l.stop();
        let l = link(&r, &ws);
        wait_until("the safe point again", || r.is_safe());
        assert_eq!(l.failed(), None);
        l.stop();
    }

    #[test]
    fn a_reader_has_snapshots_soon_after_it_attaches() {
        let (mem, e) = writer();
        let tm = e.txn();
        let a = tm.assign_xid().unwrap();
        let b = tm.assign_xid().unwrap();
        tm.commit(b).unwrap();
        e.wal().flush_all();
        // No checkpoint and no periodic record here: only the record the
        // writer logs for the attaching reader can give it snapshots.
        let r = Arc::new(Reader::start(mem.clone(), cfg(), 64).unwrap());
        let ws = senders(&e);
        let l = link(&r, &ws);
        wait_until("snapshots", || r.has_snapshots());
        assert!(r.is_safe());
        let snap = r.txn().snapshot();
        assert_eq!(snap.running, [a]);
        assert!(snap.xmax > b);
        tm.abort(a).unwrap();

        // Attached again, it gets a new list.
        ws.stop();
        wait_until("the link to notice", || !l.connected());
        l.stop();
        let before = e.wal().insert_lsn();
        let ws = senders(&e);
        let l = link(&r, &ws);
        wait_until("the record of the second attach", || {
            e.wal().insert_lsn() > before
        });
        wait_until("the abort", || r.txn().snapshot().running.is_empty());
        l.stop();
        drop(ws);
    }

    #[test]
    fn the_writers_vacuum_horizon_respects_a_readers_snapshots() {
        let (mem, e) = writer();
        let tm = e.txn();
        let r = Arc::new(Reader::start(mem.clone(), cfg(), 64).unwrap());
        let ws = senders(&e);
        let l = link(&r, &ws);
        wait_until("snapshots", || r.has_snapshots());

        // A reader session holds a snapshot while the writer moves on.
        let rt = r.txn().clone();
        let session = rt.begin();
        let held = rt.snapshot_for(session);
        for _ in 0..3 {
            let x = tm.assign_xid().unwrap();
            tm.commit(x).unwrap();
        }
        e.wal().flush_all();
        let next = tm.next_xid();
        assert!(held.xmin < next);
        wait_until("the reader to replay the commits", || {
            rt.snapshot().xmax == next
        });
        // Whatever the reader reported in between, the horizon stays at
        // its open snapshot.
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(tm.oldest_xmin(), held.xmin);

        // The snapshot released, the horizon follows the reader's replay.
        rt.release_snapshot(session);
        wait_until("the horizon to advance", || tm.oldest_xmin() == next);

        // A reader that is away holds nothing.
        let session = rt.begin();
        let held = rt.snapshot_for(session);
        let x = tm.assign_xid().unwrap();
        tm.commit(x).unwrap();
        e.wal().flush_all();
        wait_until("the horizon to be held again", || {
            rt.snapshot().xmax == x.next() && tm.oldest_xmin() == held.xmin
        });
        l.stop();
        wait_until("the horizon to be let go", || tm.oldest_xmin() == x.next());
        drop(ws);
    }

    #[test]
    fn an_excluded_reader_attaches_again() {
        let (mem, e) = writer();
        let readers = e.wal().readers();
        readers.configure(Duration::from_millis(100), 0);
        let ws = senders(&e);
        let r = Arc::new(Reader::start(mem.clone(), cfg(), 64).unwrap());
        let l = link(&r, &ws);
        wait_until("the safe point", || r.is_safe());
        let first = r.safe_point().unwrap();

        // A page write that needs WAL no reader can have replayed (it is
        // not flushed): the wait runs out and the reader is excluded.
        insert(&e, 50);
        let beyond = Lsn(e.wal().flushed_lsn().0 + (1 << 20));
        readers.wait_for(beyond);
        assert_eq!(readers.count(), 0);

        // The writer tells it and disconnects; the reader comes back and
        // is safe from a later point on.
        wait_until("the reader to be safe again", || {
            readers.count() == 1 && r.safe_point().is_some_and(|p| p > first) && r.is_safe()
        });
        assert_eq!((l.failed(), r.error()), (None, None));
        assert_eq!(rows(&r), 50);
        l.stop();
    }

    #[test]
    fn the_link_fails_when_the_writer_removed_wal_the_reader_needs() {
        let (mem, e) = writer();
        let ws = senders(&e);
        let r = Arc::new(Reader::start(mem.clone(), cfg(), 64).unwrap());
        // The reader stops following (as if frozen) and is not attached:
        // the checkpoint removes the segments it would need.
        r.freeze();
        insert(&e, 600);
        e.checkpoint().unwrap();
        assert!(segments(&mem).first() > Some(&0));

        let l = link(&r, &ws);
        wait_until("the link to give up", || l.failed().is_some());
        assert_eq!(
            l.failed().unwrap(),
            "requested WAL segment 0 has already been removed"
        );
        assert!(!l.connected());
        assert!(!r.is_safe());
        l.stop();
    }
    /// The writer of `mem` started under a lease of `epoch`, which its
    /// writes are checked against (an error instead of an abort).
    fn writer_at(mem: &Arc<MemBackend>, epoch: u64) -> (Arc<Engine>, Arc<crate::cluster::Lease>) {
        use crate::cluster::{FencedBackend, Lease, LeaseFlush};
        let lease = Arc::new(Lease::new(epoch));
        lease.grant(epoch, Instant::now(), Duration::from_secs(3600));
        let e = Engine::start_with(
            Arc::new(FencedBackend::returning_errors(mem.clone(), lease.clone())),
            Arc::new(LeaseFlush(lease.clone())),
            cfg(),
            256,
            crate::wal::StartOptions {
                epoch: Some(epoch),
                ..Default::default()
            },
        )
        .unwrap();
        (Arc::new(e), lease)
    }

    #[test]
    fn a_reader_leaves_a_writer_of_a_past_epoch_for_the_new_one() {
        let (mem, e) = writer();
        insert(&e, 20);
        drop(e);
        // An address nobody listens on comes first in the list.
        let nobody = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap()
        };
        let (old, old_lease) = writer_at(&mem, 1);
        let ws_old = senders(&old);
        // The node that takes over later listens already, like a reader
        // would not; here it is simply not the writer yet.
        let r = Arc::new(Reader::start(mem.clone(), cfg(), 64).unwrap());
        assert_eq!(r.writer_epoch(), 1);
        let list = |more: &str| ReceiverConfig {
            primary: format!("{nobody},{}{more}", ws_old.local_addrs()[0]),
            secret: SECRET.to_vec(),
            name: "r1".into(),
            retry: Duration::from_millis(50),
            timeout: Duration::from_secs(5),
        };
        let l = ReaderLink::start(r.clone(), list("")).unwrap();
        wait_until("attached to the old writer", || r.is_safe());
        assert!(status(&ws_old).is_some());
        l.stop();
        wait_until("detached", || status(&ws_old).is_none());

        // Another node takes over at epoch 2 while the old writer is
        // frozen: awake again it still answers on the network, but its
        // lease is over and it can write nothing.
        old_lease.revoke();
        let (new, _lease) = writer_at(&mem, 2);
        let ws_new = senders(&new);
        let end = insert(&new, 10);
        // The reader finds the new writer's WAL by itself. (Attached to
        // the old writer before that, its first report would make that
        // writer log the running transactions: the write that aborts a
        // fenced writer, which the process tests cover.)
        wait_until("the new epoch in the WAL", || r.writer_epoch() == 2);
        let l =
            ReaderLink::start(r.clone(), list(&format!(",{}", ws_new.local_addrs()[0]))).unwrap();
        // Whichever it reaches first, it ends up with the new writer:
        // the WAL shows epoch 2, the old writer says 1.
        wait_until("attached to the new writer", || {
            status(&ws_new).is_some() && r.is_safe() && r.replayed() >= end
        });
        assert_eq!(r.writer_epoch(), 2);
        assert_eq!(rows(&r), 30);
        // It stays there.
        std::thread::sleep(Duration::from_millis(300));
        assert!(status(&ws_new).is_some());
        assert!(status(&ws_old).is_none());
        assert!(r.is_safe());
        l.stop();
        drop((ws_old, ws_new));
    }
}
