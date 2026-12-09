//! Per-page WAL index of a reader node: page → where in the WAL the page
//! was changed (PolarDB's LogIndex).
//!
//! Indexing a record costs a map insert per page it touches; the record
//! itself stays in the WAL and is read again when one of its pages is
//! used. An entry is the record's start LSN. Record ends are the only
//! values a page LSN takes, so a page whose LSN is `l` lacks exactly the
//! records of its list that start at or after `l`.
//!
//! A record that rebuilds a page by itself (a full page image, or a
//! page initialization) makes the page's earlier entries useless, so they
//! are dropped: with full page writes the first change of a page after
//! each checkpoint is such a record, which bounds a page's list by one
//! checkpoint cycle and lets replay start without reading the disk.
//!
//! The index is trimmed when the reader sees a checkpoint record: the
//! writer wrote every change before that checkpoint's redo point to disk
//! before logging the record, so entries before it are covered by the
//! disk. The reader's in-memory pages are kept current as records
//! arrive, so they lose nothing. A page being read from disk while a
//! trim runs is caught by [`Pending::floor`].

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::RwLock;

use crate::buffer::BufferTag;
use crate::storage::backend::RelFileId;
use crate::storage::page::Lsn;
use crate::wal::record::Record;

/// The WAL positions that changed one page.
#[derive(Debug, Default)]
struct PageLog {
    /// Start LSNs of the records, ascending.
    lsns: Vec<Lsn>,
    /// The first record rebuilds the page without its old contents.
    rebuilds: bool,
}

#[derive(Debug, Default)]
struct Inner {
    pages: HashMap<BufferTag, PageLog>,
    /// Entries before this LSN have been trimmed.
    floor: Lsn,
    /// Relations deleted by the records indexed so far. Kept for good:
    /// a snapshot of any age may still name one (file ids are not used
    /// again, and a drop costs four bytes here).
    dropped: HashSet<RelFileId>,
}

/// What a copy of a page lacks, from [`WalIndex::pending`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pending {
    /// Start LSNs of the records to apply, in order.
    pub lsns: Vec<Lsn>,
    /// The first of `lsns` rebuilds the page: any contents (a zeroed
    /// page) will do as the starting point, the disk need not be read.
    pub rebuilds: bool,
    /// The index's trim point when the answer was made. If it differs
    /// from [`WalIndex::floor`] taken before the page was read from disk,
    /// a trim ran in between and the copy may predate it: read again.
    pub floor: Lsn,
}

/// The per-page WAL index.
#[derive(Debug)]
pub struct WalIndex {
    inner: RwLock<Inner>,
    /// End of the last record indexed: the reader's replay position.
    indexed: AtomicU64,
}

impl WalIndex {
    /// An empty index of a reader whose WAL scan starts at `start` (a
    /// checkpoint's redo point: the disk covers everything before it).
    pub fn new(start: Lsn) -> Self {
        Self {
            inner: RwLock::new(Inner {
                pages: HashMap::new(),
                floor: start,
                dropped: HashSet::new(),
            }),
            indexed: AtomicU64::new(start.0),
        }
    }

    /// Indexes the record stored at `start..end`. Records must be added in
    /// WAL order. Returns the relations the record deletes (a commit or
    /// abort that drops files); their entries are gone from the index and
    /// the caller must discard their pages.
    pub fn add(&self, start: Lsn, end: Lsn, rec: &Record) -> Vec<RelFileId> {
        let dropped = crate::txn::clog::dropped_rels(rec);
        if !rec.blocks.is_empty() || !dropped.is_empty() {
            let mut g = self.inner.write();
            for b in &rec.blocks {
                let log = g
                    .pages
                    .entry(BufferTag {
                        rel: b.rel,
                        blk: b.blk,
                    })
                    .or_default();
                if b.image.is_some() || b.will_init {
                    log.lsns.clear();
                    log.rebuilds = true;
                }
                // A record naming the page twice is one entry.
                if log.lsns.last() != Some(&start) {
                    log.lsns.push(start);
                }
            }
            if !dropped.is_empty() {
                g.pages.retain(|tag, _| !dropped.contains(&tag.rel));
                g.dropped.extend(dropped.iter().copied());
            }
        }
        self.indexed.store(end.0, Ordering::SeqCst);
        dropped
    }

    /// Whether a record indexed so far deleted `rel`. Its pages can no
    /// longer be built: the index has let go of their records.
    pub fn is_dropped(&self, rel: RelFileId) -> bool {
        self.inner.read().dropped.contains(&rel)
    }

    /// End of the last record indexed.
    pub fn indexed(&self) -> Lsn {
        Lsn(self.indexed.load(Ordering::SeqCst))
    }

    /// The trim point: entries before it are gone.
    pub fn floor(&self) -> Lsn {
        self.inner.read().floor
    }

    /// The records a copy of `tag` lacks. `have` is the copy's page LSN;
    /// `None` asks for every record (no copy at hand).
    pub fn pending(&self, tag: BufferTag, have: Option<Lsn>) -> Pending {
        let g = self.inner.read();
        let Some(log) = g.pages.get(&tag) else {
            return Pending {
                lsns: Vec::new(),
                rebuilds: false,
                floor: g.floor,
            };
        };
        let from = have.map_or(0, |l| log.lsns.partition_point(|s| *s < l));
        Pending {
            lsns: log.lsns[from..].to_vec(),
            rebuilds: log.rebuilds && from == 0 && !log.lsns.is_empty(),
            floor: g.floor,
        }
    }

    /// Drops the entries before `redo`, the redo point of a checkpoint
    /// whose record has been indexed. Returns how many were dropped.
    pub fn trim(&self, redo: Lsn) -> usize {
        let mut g = self.inner.write();
        if redo <= g.floor {
            return 0;
        }
        g.floor = redo;
        let mut n = 0;
        g.pages.retain(|_, log| {
            let cut = log.lsns.partition_point(|s| *s < redo);
            if cut > 0 {
                log.lsns.drain(..cut);
                log.rebuilds = false;
                n += cut;
            }
            !log.lsns.is_empty()
        });
        n
    }

    /// Number of pages with entries.
    pub fn pages(&self) -> usize {
        self.inner.read().pages.len()
    }

    /// Number of entries.
    pub fn entries(&self) -> usize {
        self.inner.read().pages.values().map(|l| l.lsns.len()).sum()
    }

    /// The pages with entries (for tests and diagnostics).
    pub fn tags(&self) -> Vec<BufferTag> {
        self.inner.read().pages.keys().copied().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::btree::BTree;
    use crate::access::btree::key::encode_key;
    use crate::access::heap::HeapFile;
    use crate::access::tuple::{TupleDesc, form_tuple};
    use crate::buffer::SingleModeFlush;
    use crate::reader::redo_for_page;
    use crate::storage::AlignedBuf;
    use crate::storage::backend::{FenceToken, FixedFence};
    use crate::storage::disk::DiskManager;
    use crate::storage::mem::MemBackend;
    use crate::storage::page::{BlockNumber, PAGE_SIZE, page_lsn};
    use crate::txn::{CommandId, Xid};
    use crate::types::{DataType, Value};
    use crate::wal::record::{BlockRef, RmgrId};
    use crate::wal::{Engine, WalConfig, WalReader, initdb};
    use std::sync::Arc;

    const FENCE: FenceToken = FenceToken::new(1);
    const HEAP: RelFileId = RelFileId(100);
    const IDX: RelFileId = RelFileId(101);

    fn tag(rel: u32, blk: u32) -> BufferTag {
        BufferTag {
            rel: RelFileId(rel),
            blk: BlockNumber(blk),
        }
    }

    /// A record touching `pages`; `init` marks the pages it rebuilds.
    fn rec(pages: &[(BufferTag, bool)]) -> Record {
        let mut r = Record::new(RmgrId::Heap, 0);
        for (t, init) in pages {
            let mut b = BlockRef::new(t.rel, t.blk);
            b.will_init = *init;
            r.blocks.push(b);
        }
        r
    }

    fn lsns(v: &[u64]) -> Vec<Lsn> {
        v.iter().map(|l| Lsn(*l)).collect()
    }

    #[test]
    fn pending_is_what_a_copy_lacks() {
        let ix = WalIndex::new(Lsn(100));
        let (a, b) = (tag(1, 0), tag(1, 1));
        ix.add(Lsn(100), Lsn(140), &rec(&[(a, false)]));
        ix.add(Lsn(140), Lsn(200), &rec(&[(a, false), (b, false)]));
        ix.add(Lsn(200), Lsn(260), &rec(&[(b, false)]));
        assert_eq!(ix.indexed(), Lsn(260));
        assert_eq!((ix.pages(), ix.entries()), (2, 4));

        // No copy: everything. A copy at a record's end: what follows.
        assert_eq!(ix.pending(a, None).lsns, lsns(&[100, 140]));
        assert_eq!(ix.pending(a, Some(Lsn(50))).lsns, lsns(&[100, 140]));
        assert_eq!(ix.pending(a, Some(Lsn(140))).lsns, lsns(&[140]));
        assert_eq!(ix.pending(a, Some(Lsn(200))).lsns, lsns(&[]));
        assert_eq!(ix.pending(b, Some(Lsn(200))).lsns, lsns(&[200]));
        assert!(!ix.pending(a, None).rebuilds);
        // A page the WAL has not touched lacks nothing.
        let none = ix.pending(tag(9, 9), None);
        assert_eq!((none.lsns.len(), none.rebuilds), (0, false));
    }

    #[test]
    fn a_rebuilding_record_replaces_the_earlier_entries() {
        let ix = WalIndex::new(Lsn(100));
        let a = tag(1, 0);
        ix.add(Lsn(100), Lsn(140), &rec(&[(a, false)]));
        ix.add(Lsn(140), Lsn(200), &rec(&[(a, true)]));
        ix.add(Lsn(200), Lsn(260), &rec(&[(a, false)]));
        let p = ix.pending(a, None);
        assert_eq!((p.lsns, p.rebuilds), (lsns(&[140, 200]), true));
        // A copy that already has the rebuilding record starts from itself.
        let p = ix.pending(a, Some(Lsn(200)));
        assert_eq!((p.lsns, p.rebuilds), (lsns(&[200]), false));
        // A full page image rebuilds too.
        let mut r = rec(&[(a, false)]);
        r.blocks[0].image = Some(vec![0; PAGE_SIZE]);
        ix.add(Lsn(260), Lsn(300), &r);
        let p = ix.pending(a, Some(Lsn(140)));
        assert_eq!((p.lsns, p.rebuilds), (lsns(&[260]), true));
        // The same page twice in a record is one entry.
        ix.add(Lsn(300), Lsn(340), &rec(&[(a, false), (a, false)]));
        assert_eq!(ix.pending(a, None).lsns, lsns(&[260, 300]));
    }

    #[test]
    fn trim_drops_what_the_disk_covers() {
        let ix = WalIndex::new(Lsn(100));
        let (a, b, c) = (tag(1, 0), tag(1, 1), tag(2, 0));
        ix.add(Lsn(100), Lsn(140), &rec(&[(a, true), (b, true)]));
        ix.add(Lsn(140), Lsn(200), &rec(&[(a, false)]));
        ix.add(Lsn(200), Lsn(260), &rec(&[(a, false), (c, true)]));
        assert_eq!(ix.floor(), Lsn(100));

        assert_eq!(ix.trim(Lsn(200)), 3);
        assert_eq!(ix.floor(), Lsn(200));
        // The rest of `a` no longer starts with its rebuilding record.
        let p = ix.pending(a, None);
        assert_eq!(
            (p.lsns, p.rebuilds, p.floor),
            (lsns(&[200]), false, Lsn(200))
        );
        assert_eq!(ix.pending(b, None).lsns, lsns(&[]));
        assert!(ix.pending(c, None).rebuilds);
        assert_eq!((ix.pages(), ix.entries()), (2, 2));
        // Trimming to an older point does nothing.
        assert_eq!(ix.trim(Lsn(150)), 0);
        assert_eq!(ix.floor(), Lsn(200));
    }

    #[test]
    fn a_commit_that_deletes_a_relation_removes_its_pages() {
        let ix = WalIndex::new(Lsn(100));
        ix.add(
            Lsn(100),
            Lsn(140),
            &rec(&[(tag(1, 0), true), (tag(2, 0), true)]),
        );
        ix.add(Lsn(140), Lsn(180), &rec(&[(tag(1, 7), true)]));
        // An outcome record: the time, then the relation files to delete.
        let mut commit = Record::new(RmgrId::Xact, crate::txn::clog::xact_info::COMMIT);
        commit.xid = Xid(9);
        commit.main = 77i64.to_le_bytes().to_vec();
        commit.main.extend(1u32.to_le_bytes());
        assert!(!ix.is_dropped(RelFileId(1)));
        assert_eq!(ix.add(Lsn(180), Lsn(220), &commit), vec![RelFileId(1)]);
        assert_eq!(ix.tags(), vec![tag(2, 0)]);
        // Remembered, also past a trim: its pages cannot be built again.
        ix.trim(Lsn(220));
        assert!(ix.is_dropped(RelFileId(1)) && !ix.is_dropped(RelFileId(2)));
        assert_eq!(ix.indexed(), Lsn(220));
    }

    fn cfg() -> WalConfig {
        WalConfig {
            timeline: 1,
            segment_size: 256 * 1024,
        }
    }

    fn key(id: i64) -> Vec<u8> {
        let mut k = Vec::new();
        encode_key(&[DataType::Int8], &[Value::Int8(id)], &mut k).unwrap();
        k
    }

    fn load(e: &Engine, ids: std::ops::Range<i64>) {
        let desc = TupleDesc::new(vec![DataType::Int8, DataType::Text]).unwrap();
        let heap = HeapFile::open(HEAP, e.pool().clone()).unwrap();
        let tree = BTree::open(IDX, e.pool().clone()).unwrap();
        for i in ids {
            let t = form_tuple(
                &desc,
                &[Value::Int8(i), Value::Text("r".repeat(120))],
                Xid(7),
                CommandId(0),
            )
            .unwrap();
            let tid = heap.insert(&t).unwrap();
            tree.insert(&key(i), tid).unwrap();
        }
        e.wal().flush_all();
    }

    /// What a reader does with the WAL of a writer: indexes it, and
    /// builds each page on demand from the disk copy and the page's
    /// records.
    struct Lazy {
        mem: Arc<MemBackend>,
        index: WalIndex,
        rd: WalReader,
        /// The reader's copies, as its buffer pool would hold them.
        cached: HashMap<BufferTag, AlignedBuf>,
        /// Pages whose starting point was the disk, not a rebuild.
        from_disk: usize,
    }

    impl Lazy {
        fn new(mem: &Arc<MemBackend>, redo: Lsn) -> Self {
            Self {
                mem: mem.clone(),
                index: WalIndex::new(redo),
                rd: WalReader::new(mem.clone(), cfg(), redo, None).unwrap(),
                cached: HashMap::new(),
                from_disk: 0,
            }
        }

        /// Indexes the WAL written since the last call.
        fn index_new_wal(&mut self) -> usize {
            // The segment being read is cached by the WAL reader.
            self.rd.refresh(Lsn(u64::MAX)).unwrap();
            let mut n = 0;
            while let Some((start, end, d)) = self.rd.next_record().unwrap() {
                self.index.add(start, end, &d.record);
                n += 1;
            }
            n
        }

        /// The page as of the indexed position.
        fn page(&mut self, tag: BufferTag) -> &AlignedBuf {
            if !self.cached.contains_key(&tag) {
                let mut buf = AlignedBuf::new(PAGE_SIZE).unwrap();
                if !self.index.pending(tag, None).rebuilds {
                    DiskManager::new(self.mem.clone())
                        .read_page(tag.rel, tag.blk, &mut buf)
                        .unwrap();
                    self.from_disk += 1;
                }
                self.cached.insert(tag, buf);
            }
            let page = self.cached.get_mut(&tag).unwrap();
            let pending = self.index.pending(tag, Some(page_lsn(page)));
            for lsn in pending.lsns {
                let mut one = WalReader::new(self.mem.clone(), cfg(), lsn, None).unwrap();
                let (start, end, d) = one.next_record().unwrap().unwrap();
                assert_eq!(start, lsn);
                redo_for_page(tag, &d.record, end, page).unwrap();
            }
            page
        }
    }

    /// The page without its checksum field (bytes 8..12 of the header),
    /// which is stamped only on the copy that goes to disk.
    fn masked(page: &[u8]) -> Vec<u8> {
        let mut p = page.to_vec();
        p[8..12].fill(0);
        p
    }

    fn assert_same_pages(e: &Engine, lazy: &mut Lazy) {
        let tags = lazy.index.tags();
        assert!(!tags.is_empty());
        for t in tags {
            let ours = masked(lazy.page(t));
            let theirs = masked(&e.pool().fetch(t).unwrap().read());
            assert!(ours == theirs, "page {t:?} differs from the writer's");
        }
    }

    #[test]
    fn lazy_replay_builds_the_writers_pages() {
        let mem = Arc::new(MemBackend::default());
        initdb(mem.clone(), Arc::new(FixedFence(FENCE)), cfg()).unwrap();
        let e = Engine::start(
            mem.clone(),
            Arc::new(SingleModeFlush::new(FENCE)),
            cfg(),
            512,
        )
        .unwrap();
        e.create_relation(HEAP).unwrap();
        e.create_relation(IDX).unwrap();
        BTree::create(IDX, e.pool().clone()).unwrap();
        load(&e, 0..200);
        // The disk now has these rows; the reader starts at this redo.
        let redo = e.checkpoint().unwrap();

        let mut lazy = Lazy::new(&mem, redo);
        load(&e, 200..600);
        assert!(lazy.index_new_wal() > 400);
        // Nothing was written since the checkpoint: the writer's pages
        // exist only in its buffer pool and in the WAL.
        assert_same_pages(&e, &mut lazy);
        // Full page writes: every page starts from a record.
        assert_eq!(lazy.from_disk, 0);

        // More WAL: the copies the reader holds are brought forward.
        load(&e, 600..900);
        assert!(lazy.index_new_wal() > 300);
        assert_same_pages(&e, &mut lazy);

        // A checkpoint: the disk covers what precedes its redo point.
        // The reader's copies are current, so it trims.
        let redo = e.checkpoint().unwrap();
        load(&e, 900..1000);
        lazy.index_new_wal();
        assert_same_pages(&e, &mut lazy);
        let entries = lazy.index.entries();
        assert!(lazy.index.trim(redo) > 600);
        assert!(lazy.index.entries() < entries);
        assert_same_pages(&e, &mut lazy);

        // A reader that starts now reads the untouched pages from disk.
        let mut late = Lazy::new(&mem, redo);
        late.index_new_wal();
        assert_same_pages(&e, &mut late);
        let root = BufferTag {
            rel: IDX,
            blk: BlockNumber(0),
        };
        let theirs = masked(&e.pool().fetch(root).unwrap().read());
        assert!(masked(late.page(root)) == theirs);
    }
}
