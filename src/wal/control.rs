//! Control file: where recovery starts.
//!
//! Two 4KB blocks are written alternately, each with a sequence number and
//! a CRC; the valid block with the highest sequence number is current. A
//! torn write can only damage the block being written, so the other one is
//! still valid (DESIGN r6). No rename is needed, so this also works on raw
//! block device backends.
//!
//! ```text
//! 0 magic u32 | 4 version u32 | 8 seq u64 | 16 state u8 | 20 timeline u32
//! 24 checkpoint u64 | 32 redo u64 | 40 next_xid u64 | 48 next_oid u32 |
//! 52 backup_end u64 | 60 target kind u8 | 64 target value u64 |
//! 72 archive path length u16 | 76 archive path (UTF-8) |
//! 2124 target timeline u32 | 2128 epoch u64 | ... | 4092 crc u32
//! ```
//!
//! Target kind 0 means no recovery request; the archive path is empty
//! when the request has no archive. Target timeline 0 means the latest
//! (DESIGN r22); older control files have zeros there. Epoch 0 means
//! the node has never held the writer lease (DESIGN r25); control files
//! from before it have zeros there too.

use std::sync::Arc;

use super::{Result, WalError, fatal};
use crate::storage::backend::{FenceSource, FileKey, StorageBackend};
use crate::storage::page::Lsn;
use crate::storage::{AlignedBuf, IO_ALIGN};
use crate::txn::Xid;

const MAGIC: u32 = 0x4D59_4442; // "TIDEMARK"
const VERSION: u32 = 2;
const CRC_OFF: usize = IO_ALIGN - 4;
const PATH_OFF: usize = 76;
/// Longest archive path the control file holds.
pub const MAX_ARCHIVE_PATH: usize = 2048;
const TIMELINE_OFF: usize = PATH_OFF + MAX_ARCHIVE_PATH;
const EPOCH_OFF: usize = TIMELINE_OFF + 4;

/// Cluster state recorded in the control file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum DbState {
    /// Cleanly shut down; no recovery needed.
    Shutdown = 1,
    /// Running (or crashed while running).
    InProduction = 2,
    /// Recovery was in progress.
    InRecovery = 3,
}

impl DbState {
    fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Shutdown),
            2 => Some(Self::InProduction),
            3 => Some(Self::InRecovery),
            _ => None,
        }
    }
}

/// Where a requested recovery stops (DESIGN r16, recovery_target_inclusive
/// semantics).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryTarget {
    /// The end of the available WAL.
    End,
    /// Before the first record that starts at or after this LSN.
    Lsn(Lsn),
    /// After the commit or abort record of this transaction.
    Xid(Xid),
    /// Before the first commit or abort record later than this time
    /// (microseconds since 2000-01-01 UTC).
    Time(i64),
    /// Never stops: a standby replays the WAL it receives until it is
    /// promoted (DESIGN r19). Kept across restarts like any request.
    Standby,
}

impl RecoveryTarget {
    fn encode(self) -> (u8, u64) {
        match self {
            Self::End => (1, 0),
            Self::Lsn(l) => (2, l.0),
            Self::Xid(x) => (3, x.0),
            Self::Time(t) => (4, t as u64),
            Self::Standby => (5, 0),
        }
    }

    fn decode(kind: u8, v: u64) -> Option<Option<Self>> {
        Some(match kind {
            0 => None,
            1 => Some(Self::End),
            2 => Some(Self::Lsn(Lsn(v))),
            3 => Some(Self::Xid(Xid(v))),
            4 => Some(Self::Time(v as i64)),
            5 => Some(Self::Standby),
            _ => return None,
        })
    }
}

/// A recovery to run at the next startup (`tidemark restore`): it ends with a
/// new timeline, which clears the request in the same control file write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryRequest {
    pub target: RecoveryTarget,
    /// The WAL archive to restore segments from.
    pub archive: Option<String>,
    /// The timeline to recover to (`None`: the latest, DESIGN r22).
    pub timeline: Option<u32>,
}

/// Control file contents.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlData {
    pub state: DbState,
    pub timeline: u32,
    /// Start of the latest checkpoint record.
    pub checkpoint: Lsn,
    /// Where redo starts for that checkpoint.
    pub redo: Lsn,
    /// Next transaction ID to assign.
    pub next_xid: Xid,
    /// OIDs below this may have been used (upper bound logged so far).
    pub next_oid: u32,
    /// For a base backup: recovery must replay WAL up to here before the
    /// data is consistent (`INVALID`: no backup to finish).
    pub backup_end: Lsn,
    pub recovery: Option<RecoveryRequest>,
    /// The epoch of the writer lease this node last held (0: never; in
    /// ha mode, DESIGN r25).
    pub epoch: u64,
}

impl ControlData {
    fn encode(&self, seq: u64, block: &mut [u8]) {
        block.fill(0);
        block[0..4].copy_from_slice(&MAGIC.to_le_bytes());
        block[4..8].copy_from_slice(&VERSION.to_le_bytes());
        block[8..16].copy_from_slice(&seq.to_le_bytes());
        block[16] = self.state as u8;
        block[20..24].copy_from_slice(&self.timeline.to_le_bytes());
        block[24..32].copy_from_slice(&self.checkpoint.0.to_le_bytes());
        block[32..40].copy_from_slice(&self.redo.0.to_le_bytes());
        block[40..48].copy_from_slice(&self.next_xid.0.to_le_bytes());
        block[48..52].copy_from_slice(&self.next_oid.to_le_bytes());
        block[52..60].copy_from_slice(&self.backup_end.0.to_le_bytes());
        if let Some(r) = &self.recovery {
            let (kind, v) = r.target.encode();
            block[60] = kind;
            block[64..72].copy_from_slice(&v.to_le_bytes());
            let path = r.archive.as_deref().unwrap_or("").as_bytes();
            let n = path.len().min(MAX_ARCHIVE_PATH);
            block[72..74].copy_from_slice(&(n as u16).to_le_bytes());
            block[PATH_OFF..PATH_OFF + n].copy_from_slice(&path[..n]);
            block[TIMELINE_OFF..TIMELINE_OFF + 4]
                .copy_from_slice(&r.timeline.unwrap_or(0).to_le_bytes());
        }
        block[EPOCH_OFF..EPOCH_OFF + 8].copy_from_slice(&self.epoch.to_le_bytes());
        let crc = crc32c::crc32c(&block[..CRC_OFF]);
        block[CRC_OFF..].copy_from_slice(&crc.to_le_bytes());
    }

    /// Returns `(seq, data)` if the block is valid.
    fn decode(block: &[u8]) -> Option<(u64, Self)> {
        let u32_at =
            |i: usize| u32::from_le_bytes([block[i], block[i + 1], block[i + 2], block[i + 3]]);
        let u64_at = |i: usize| {
            let mut a = [0u8; 8];
            a.copy_from_slice(&block[i..i + 8]);
            u64::from_le_bytes(a)
        };
        if u32_at(0) != MAGIC
            || u32_at(4) != VERSION
            || crc32c::crc32c(&block[..CRC_OFF]) != u32_at(CRC_OFF)
        {
            return None;
        }
        let recovery = match RecoveryTarget::decode(block[60], u64_at(64))? {
            None => None,
            Some(target) => {
                let n = usize::from(u16::from_le_bytes([block[72], block[73]]));
                let path = std::str::from_utf8(block.get(PATH_OFF..PATH_OFF + n)?).ok()?;
                let tl = u32_at(TIMELINE_OFF);
                Some(RecoveryRequest {
                    target,
                    archive: (!path.is_empty()).then(|| path.to_owned()),
                    timeline: (tl != 0).then_some(tl),
                })
            }
        };
        Some((
            u64_at(8),
            Self {
                state: DbState::from_u8(block[16])?,
                timeline: u32_at(20),
                checkpoint: Lsn(u64_at(24)),
                redo: Lsn(u64_at(32)),
                next_xid: Xid(u64_at(40)),
                next_oid: u32_at(48),
                backup_end: Lsn(u64_at(52)),
                recovery,
                epoch: u64_at(EPOCH_OFF),
            },
        ))
    }
}

/// Handle for updating the control file.
#[derive(Debug)]
pub struct ControlFile {
    backend: Arc<dyn StorageBackend>,
    fence: Arc<dyn FenceSource>,
    seq: u64,
}

impl ControlFile {
    /// Creates the control file with initial contents (initdb).
    pub fn create(
        backend: Arc<dyn StorageBackend>,
        fence: Arc<dyn FenceSource>,
        data: &ControlData,
    ) -> Result<Self> {
        backend.create(FileKey::Control, fence.fence_token())?;
        let zeros = AlignedBuf::new(2 * IO_ALIGN)?;
        backend.write_at(FileKey::Control, 0, &zeros, fence.fence_token())?;
        let mut cf = Self {
            backend,
            fence,
            seq: 0,
        };
        cf.write(data);
        Ok(cf)
    }

    /// Reads the current contents.
    pub fn open(
        backend: Arc<dyn StorageBackend>,
        fence: Arc<dyn FenceSource>,
    ) -> Result<(Self, ControlData)> {
        let best = Self::newest(backend.as_ref())?;
        Ok((
            Self {
                backend,
                fence,
                seq: best.0,
            },
            best.1,
        ))
    }

    /// The newest valid block and its sequence number.
    fn newest(backend: &dyn StorageBackend) -> Result<(u64, ControlData)> {
        let mut buf = AlignedBuf::new(2 * IO_ALIGN)?;
        backend.read_at(FileKey::Control, 0, &mut buf)?;
        [&buf[..IO_ALIGN], &buf[IO_ALIGN..]]
            .into_iter()
            .filter_map(ControlData::decode)
            .max_by_key(|(seq, _)| *seq)
            .ok_or(WalError::ControlCorrupt)
    }

    /// Reads the current contents without a handle to update them (a
    /// reader node looking at the writer's control file). The writer
    /// replaces the older of the two blocks, so a block caught in the
    /// middle of a write leaves the previous contents readable.
    pub fn read(backend: &dyn StorageBackend) -> Result<ControlData> {
        Ok(Self::newest(backend)?.1)
    }

    /// Durably replaces the contents by writing the other block. Aborts the
    /// process if the write or sync fails.
    pub fn write(&mut self, data: &ControlData) {
        let seq = self.seq + 1;
        let slot = seq % 2;
        let res = AlignedBuf::new(IO_ALIGN)
            .map_err(WalError::from)
            .and_then(|mut block| {
                data.encode(seq, &mut block);
                self.backend.write_at(
                    FileKey::Control,
                    slot * IO_ALIGN as u64,
                    &block,
                    self.fence.fence_token(),
                )?;
                self.backend.sync(FileKey::Control)?;
                Ok(())
            });
        if let Err(e) = res {
            fatal("control file update failed", &e);
        }
        self.seq = seq;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::backend::{FenceToken, FixedFence};
    use crate::storage::mem::MemBackend;

    fn fence() -> Arc<dyn FenceSource> {
        Arc::new(FixedFence(FenceToken::new(1)))
    }

    fn data(n: u64) -> ControlData {
        ControlData {
            state: DbState::InProduction,
            timeline: 1,
            checkpoint: Lsn(n * 100),
            redo: Lsn(n * 90),
            next_xid: Xid(n),
            next_oid: n as u32,
            backup_end: Lsn::INVALID,
            recovery: None,
            epoch: n,
        }
    }

    #[test]
    fn recovery_request_roundtrip() {
        let mem = Arc::new(MemBackend::default());
        let mut cf = ControlFile::create(mem.clone(), fence(), &data(1)).unwrap();
        for (target, archive, timeline) in [
            (RecoveryTarget::End, None, None),
            (RecoveryTarget::Lsn(Lsn(0x1234)), Some("/arch/ive"), Some(3)),
            (RecoveryTarget::Xid(Xid(42)), Some("/a"), None),
            (RecoveryTarget::Time(-5), None, Some(7)),
        ] {
            let d = ControlData {
                backup_end: Lsn(777),
                recovery: Some(RecoveryRequest {
                    target,
                    archive: archive.map(str::to_owned),
                    timeline,
                }),
                ..data(2)
            };
            cf.write(&d);
            assert_eq!(ControlFile::open(mem.clone(), fence()).unwrap().1, d);
        }
    }

    #[test]
    fn latest_write_wins() {
        let mem = Arc::new(MemBackend::default());
        let mut cf = ControlFile::create(mem.clone(), fence(), &data(1)).unwrap();
        for n in 2..6 {
            cf.write(&data(n));
            let (_, got) = ControlFile::open(mem.clone(), fence()).unwrap();
            assert_eq!(got, data(n));
        }
    }

    #[test]
    fn torn_latest_block_falls_back_to_previous() {
        let mem = Arc::new(MemBackend::default());
        let mut cf = ControlFile::create(mem.clone(), fence(), &data(1)).unwrap();
        cf.write(&data(2)); // seq 2 -> slot 0
        mem.corrupt(FileKey::Control, 30);
        let (mut cf2, got) = ControlFile::open(mem.clone(), fence()).unwrap();
        assert_eq!(got, data(1));
        // Writing again continues after the surviving sequence number.
        cf2.write(&data(3));
        assert_eq!(ControlFile::open(mem.clone(), fence()).unwrap().1, data(3));
    }

    #[test]
    fn both_blocks_bad_is_an_error() {
        let mem = Arc::new(MemBackend::default());
        let mut cf = ControlFile::create(mem.clone(), fence(), &data(1)).unwrap();
        cf.write(&data(2));
        mem.corrupt(FileKey::Control, 30);
        mem.corrupt(FileKey::Control, IO_ALIGN + 30);
        assert!(matches!(
            ControlFile::open(mem.clone(), fence()),
            Err(WalError::ControlCorrupt)
        ));
    }
}
