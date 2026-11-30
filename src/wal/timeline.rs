//! Timeline history (DESIGN r22).
//!
//! Each timeline after the first has a history file, `TTTTTTTT.history`,
//! listing its ancestors oldest first, one line each: the ancestor
//! timeline, the LSN where the history left it (the switch point), and a
//! reason, separated by tabs. This is PostgreSQL's format, so a timeline's
//! file holds the whole chain.
//!
//! The history decides which timeline's file holds a WAL position or a
//! segment. A new timeline starts in the middle of its parent's segment:
//! its copy of that segment holds the parent's bytes up to the switch
//! point (see [`fork_segment`](super::log::fork_segment)), so for a segment the newest
//! timeline that had begun by then is the right file (PostgreSQL's
//! XLogFileReadAnyTLI).
//!
//! The data directory keeps history files next to the WAL segments; the
//! archive keeps them under the same names.

use std::fmt::Write as _;

use super::{Result, WalError, is_not_found};
use crate::storage::backend::{FenceSource, FileKey, StorageBackend};
use crate::storage::page::Lsn;
use crate::storage::{AlignedBuf, IO_ALIGN};

/// One ancestor: `timeline` ended at `end` (records before `end` are its).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryEntry {
    pub timeline: u32,
    pub end: Lsn,
    pub reason: String,
}

/// A timeline and its ancestors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimelineHistory {
    current: u32,
    /// Oldest first; timelines increase and ends never decrease.
    ancestors: Vec<HistoryEntry>,
}

impl TimelineHistory {
    /// A timeline without known ancestors (timeline 1, or a cluster whose
    /// timeline predates history files).
    pub fn root(current: u32) -> Self {
        Self {
            current,
            ancestors: Vec::new(),
        }
    }

    /// Parses the history file of `current`. Empty lines and lines
    /// starting with `#` are ignored.
    pub fn parse(current: u32, text: &str) -> Result<Self> {
        let bad = |reason: String| WalError::BadHistory {
            timeline: current,
            reason,
        };
        let mut ancestors: Vec<HistoryEntry> = Vec::new();
        for line in text.lines() {
            let line = line.trim_end_matches('\r');
            if line.trim().is_empty() || line.starts_with('#') {
                continue;
            }
            let mut f = line.splitn(3, '\t');
            let tl = f.next().and_then(|s| s.trim().parse::<u32>().ok());
            let end = f.next().and_then(Lsn::parse);
            let (Some(timeline), Some(end)) = (tl, end) else {
                return Err(bad(format!("invalid line \"{line}\"")));
            };
            if let Some(prev) = ancestors.last()
                && (timeline <= prev.timeline || end < prev.end)
            {
                return Err(bad(format!(
                    "timelines and switch points must increase: \"{line}\""
                )));
            }
            if timeline >= current {
                return Err(bad(format!(
                    "ancestor timeline {timeline} is not older than {current}"
                )));
            }
            ancestors.push(HistoryEntry {
                timeline,
                end,
                reason: f.next().unwrap_or("").to_owned(),
            });
        }
        Ok(Self { current, ancestors })
    }

    /// The history file contents of the current timeline.
    pub fn to_text(&self) -> String {
        let mut s = String::new();
        for e in &self.ancestors {
            let _ = writeln!(s, "{}\t{}\t{}", e.timeline, e.end, e.reason);
        }
        s
    }

    pub fn current(&self) -> u32 {
        self.current
    }

    pub fn ancestors(&self) -> &[HistoryEntry] {
        &self.ancestors
    }

    /// The history of timeline `timeline`, branching off this one at
    /// `switch`.
    pub fn child(&self, timeline: u32, switch: Lsn, reason: &str) -> Self {
        let mut ancestors = self.ancestors.clone();
        ancestors.push(HistoryEntry {
            timeline: self.current,
            end: switch,
            reason: reason.to_owned(),
        });
        Self {
            current: timeline,
            ancestors,
        }
    }

    /// Whether `timeline` is this timeline or one of its ancestors.
    pub fn contains(&self, timeline: u32) -> bool {
        timeline == self.current || self.ancestors.iter().any(|e| e.timeline == timeline)
    }

    /// Where the history left ancestor `timeline` (`None` for the current
    /// timeline and for timelines not in the history).
    pub fn switch_point(&self, timeline: u32) -> Option<Lsn> {
        self.ancestors
            .iter()
            .find(|e| e.timeline == timeline)
            .map(|e| e.end)
    }

    /// Where `timeline` began (zero for the oldest), if it is in the
    /// history.
    pub fn begin_of(&self, timeline: u32) -> Option<Lsn> {
        let mut begin = Lsn::INVALID;
        for e in &self.ancestors {
            if e.timeline == timeline {
                return Some(begin);
            }
            begin = e.end;
        }
        (timeline == self.current).then_some(begin)
    }

    /// The timeline whose records include position `lsn`.
    pub fn timeline_of(&self, lsn: Lsn) -> u32 {
        self.ancestors
            .iter()
            .find(|e| lsn < e.end)
            .map_or(self.current, |e| e.timeline)
    }

    /// The timelines with records in segment `segno`, newest first, each
    /// with where it ended (`None` for the current one). A reader takes
    /// the first whose file exists and ignores its bytes from the end on
    /// (PostgreSQL's XLogFileReadAnyTLI).
    pub fn timelines_for_segment(&self, segno: u64, segment_size: u64) -> Vec<(u32, Option<Lsn>)> {
        let seg_start = segno.saturating_mul(segment_size);
        let mut v = Vec::new();
        let mut begin = self.ancestors.last().map_or(Lsn::INVALID, |e| e.end);
        if begin.0 / segment_size <= segno {
            v.push((self.current, None));
        }
        for (i, e) in self.ancestors.iter().enumerate().rev() {
            let end = e.end;
            begin = if i == 0 {
                Lsn::INVALID
            } else {
                self.ancestors[i - 1].end
            };
            if begin.0 / segment_size <= segno && end.0 > seg_start {
                v.push((e.timeline, Some(end)));
            }
        }
        v
    }

    /// The timeline whose file holds segment `segno`: the newest one that
    /// had begun by the end of that segment.
    pub fn timeline_of_segment(&self, segno: u64, segment_size: u64) -> u32 {
        let mut tl = self.current;
        let mut begin = self.ancestors.last().map_or(Lsn::INVALID, |e| e.end);
        for (i, e) in self.ancestors.iter().enumerate().rev() {
            if begin.0 / segment_size <= segno {
                return tl;
            }
            tl = e.timeline;
            begin = if i == 0 {
                Lsn::INVALID
            } else {
                self.ancestors[i - 1].end
            };
        }
        tl
    }
}

/// Reads the history of `timeline` from the data directory. A timeline
/// without a history file has no known ancestors.
pub fn read(backend: &dyn StorageBackend, timeline: u32) -> Result<TimelineHistory> {
    let key = FileKey::History(timeline);
    let len = match backend.file_len(key) {
        Ok(len) => len,
        Err(e) if is_not_found(&e) => return Ok(TimelineHistory::root(timeline)),
        Err(e) => return Err(e.into()),
    };
    if len == 0 {
        return Ok(TimelineHistory::root(timeline));
    }
    let mut buf = AlignedBuf::new(len as usize)?;
    backend.read_at(key, 0, &mut buf)?;
    let n = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
    let text = std::str::from_utf8(&buf[..n]).map_err(|_| WalError::BadHistory {
        timeline,
        reason: "not UTF-8".into(),
    })?;
    TimelineHistory::parse(timeline, text)
}

/// Writes the history file of `h.current()` durably (zero padded to the
/// I/O alignment), replacing an existing one.
pub fn write(
    backend: &dyn StorageBackend,
    fence: &dyn FenceSource,
    h: &TimelineHistory,
) -> Result<()> {
    let key = FileKey::History(h.current());
    let text = h.to_text();
    let len = text.len().max(1).next_multiple_of(IO_ALIGN);
    let mut buf = AlignedBuf::new(len)?;
    buf.fill(0);
    buf[..text.len()].copy_from_slice(text.as_bytes());
    match backend.create(key, fence.fence_token()) {
        Ok(()) => {}
        Err(crate::storage::StorageError::FileIo { source, .. })
            if source.kind() == std::io::ErrorKind::AlreadyExists =>
        {
            backend.truncate(key, 0, fence.fence_token())?;
        }
        Err(e) => return Err(e.into()),
    }
    backend.write_at(key, 0, &buf, fence.fence_token())?;
    backend.sync(key)?;
    Ok(())
}

/// The history of `timeline`: the data directory's file, else the
/// archive's (copied into the data directory), else no known ancestors.
pub fn load(
    backend: &dyn StorageBackend,
    fence: &dyn FenceSource,
    archive: Option<&super::ArchiveDir>,
    timeline: u32,
) -> Result<TimelineHistory> {
    if timeline <= 1 || backend.file_len(FileKey::History(timeline)).is_ok() {
        return read(backend, timeline);
    }
    let Some(a) = archive else {
        return Ok(TimelineHistory::root(timeline));
    };
    let text = a.get_history(timeline).map_err(|e| WalError::BadHistory {
        timeline,
        reason: format!("archive {}: {e}", a.path().display()),
    })?;
    match text {
        Some(text) => {
            let h = TimelineHistory::parse(timeline, &text)?;
            write(backend, fence, &h)?;
            Ok(h)
        }
        None => Ok(TimelineHistory::root(timeline)),
    }
}

/// The timeline an archive recovery follows (DESIGN r22): `requested`, or
/// by default the newest timeline (in the archive or the data directory)
/// whose history contains `current` and left it at or after `checkpoint`
/// (where recovery starts, or the point the data files may already
/// reflect, whichever is later). Without one, `current`.
pub fn recovery_target(
    backend: &dyn StorageBackend,
    fence: &dyn FenceSource,
    archive: Option<&super::ArchiveDir>,
    current: u32,
    checkpoint: Lsn,
    requested: Option<u32>,
) -> Result<TimelineHistory> {
    let follows = |h: &TimelineHistory| {
        h.current() == current
            || (h.contains(current) && h.switch_point(current).is_some_and(|sp| sp >= checkpoint))
    };
    if let Some(t) = requested {
        let h = load(backend, fence, archive, t)?;
        if !follows(&h) {
            return Err(WalError::TargetTimeline {
                requested: t,
                current,
                checkpoint,
            });
        }
        return Ok(h);
    }
    let archived = match archive {
        Some(a) => a.max_timeline().map_err(|e| WalError::BadHistory {
            timeline: current,
            reason: format!("archive {}: {e}", a.path().display()),
        })?,
        None => None,
    };
    let newest = archived
        .unwrap_or(0)
        .max(max_local_timeline(backend)?.unwrap_or(0));
    for t in (current + 1..=newest).rev() {
        let h = load(backend, fence, archive, t)?;
        if follows(&h) {
            return Ok(h);
        }
    }
    load(backend, fence, archive, current)
}

/// The highest timeline with a history file in the data directory.
pub fn max_local_timeline(backend: &dyn StorageBackend) -> Result<Option<u32>> {
    Ok(backend
        .list()?
        .into_iter()
        .filter_map(|k| match k {
            FileKey::History(tl) => Some(tl),
            _ => None,
        })
        .max())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::backend::FixedFence;
    use crate::storage::mem::MemBackend;

    fn three() -> TimelineHistory {
        TimelineHistory::root(1)
            .child(2, Lsn(0x1_8000), "promoted")
            .child(3, Lsn(0x5_0000), "point-in-time recovery")
    }

    #[test]
    fn text_round_trip_and_lookups() {
        let h = three();
        assert_eq!(
            h.to_text(),
            "1\t0/18000\tpromoted\n2\t0/50000\tpoint-in-time recovery\n"
        );
        assert_eq!(TimelineHistory::parse(3, &h.to_text()).unwrap(), h);
        assert!(h.contains(1) && h.contains(3) && !h.contains(4));
        assert_eq!(h.switch_point(1), Some(Lsn(0x1_8000)));
        assert_eq!(h.switch_point(3), None);
        assert_eq!(h.begin_of(1), Some(Lsn(0)));
        assert_eq!(h.begin_of(2), Some(Lsn(0x1_8000)));
        assert_eq!(h.begin_of(3), Some(Lsn(0x5_0000)));
        assert_eq!(h.begin_of(9), None);
        assert_eq!(h.timeline_of(Lsn(0x1_7FFF)), 1);
        assert_eq!(h.timeline_of(Lsn(0x1_8000)), 2);
        assert_eq!(h.timeline_of(Lsn(0x5_0000)), 3);
        // 64 KiB segments: timeline 2 began inside segment 1, timeline 3
        // at the start of segment 5.
        let seg = 0x1_0000;
        let tls: Vec<u32> = (0..7).map(|s| h.timeline_of_segment(s, seg)).collect();
        assert_eq!(tls, [1, 2, 2, 2, 2, 3, 3]);
        assert_eq!(TimelineHistory::root(1).timeline_of_segment(9, seg), 1);
        let l = Lsn;
        assert_eq!(h.timelines_for_segment(0, seg), [(1, Some(l(0x1_8000)))]);
        assert_eq!(
            h.timelines_for_segment(1, seg),
            [(2, Some(l(0x5_0000))), (1, Some(l(0x1_8000)))]
        );
        assert_eq!(h.timelines_for_segment(3, seg), [(2, Some(l(0x5_0000)))]);
        // Timeline 2 ended exactly at the start of segment 5.
        assert_eq!(h.timelines_for_segment(5, seg), [(3, None)]);
    }

    #[test]
    fn parse_rejects_bad_histories() {
        assert!(TimelineHistory::parse(3, "# comment\n\n1\t0/10\tx\n").is_ok());
        for bad in [
            "1 0/10 x\n",
            "1\tzz\tx\n",
            "2\t0/10\tx\n1\t0/20\tx\n",
            "1\t0/20\tx\n2\t0/10\tx\n",
            "3\t0/10\tx\n",
        ] {
            assert!(TimelineHistory::parse(3, bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn files_in_the_data_directory() {
        let b = MemBackend::default();
        let fence = FixedFence(crate::storage::backend::FenceToken::new(1));
        assert_eq!(read(&b, 2).unwrap(), TimelineHistory::root(2));
        assert_eq!(max_local_timeline(&b).unwrap(), None);
        let h = three();
        write(&b, &fence, &h).unwrap();
        assert_eq!(read(&b, 3).unwrap(), h);
        // Rewriting replaces the contents.
        let h2 = TimelineHistory::root(1).child(3, Lsn(0x10), "again");
        write(&b, &fence, &h2).unwrap();
        assert_eq!(read(&b, 3).unwrap(), h2);
        assert_eq!(max_local_timeline(&b).unwrap(), Some(3));
    }
}
