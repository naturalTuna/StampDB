//! The running-transactions record (PostgreSQL's XLOG_RUNNING_XACTS).
//!
//! The writer logs which transactions are running, at every checkpoint
//! and now and then in between. A node that only follows the WAL (a
//! reader on the shared storage) cannot know that from the other records:
//! a transaction that started before the point the node began reading may
//! not write again for a long time. With this record the node knows every
//! xid below `next_xid` that is not listed has finished, which is what an
//! MVCC snapshot needs.
//!
//! ```text
//! main data: next_xid u64 | count u32 | xids u64 each (ascending)
//! ```
//!
//! The list is taken before the record is inserted, without holding back
//! commits (as in PostgreSQL): a listed xid may have a COMMIT or ABORT
//! record before this one. A reader must not take a listed xid as running
//! if it already knows the outcome.

use super::Xid;
use super::clog::xact_info;
use crate::wal::record::{Record, RmgrId};

/// The transactions running on the writer at some moment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunningXacts {
    /// First xid not assigned yet.
    pub next_xid: Xid,
    /// Running xids, ascending, all below `next_xid`.
    pub xids: Vec<Xid>,
}

impl RunningXacts {
    /// The oldest running xid (`next_xid` if none runs).
    pub fn oldest(&self) -> Xid {
        self.xids.first().copied().unwrap_or(self.next_xid)
    }

    /// The WAL record carrying this list.
    pub fn to_record(&self) -> Record {
        let mut rec = Record::new(RmgrId::Xact, xact_info::RUNNING_XACTS);
        let mut main = Vec::with_capacity(12 + 8 * self.xids.len());
        main.extend_from_slice(&self.next_xid.0.to_le_bytes());
        main.extend_from_slice(&(self.xids.len() as u32).to_le_bytes());
        for x in &self.xids {
            main.extend_from_slice(&x.0.to_le_bytes());
        }
        rec.main = main;
        rec
    }

    /// Decodes a running-transactions record; `None` if `rec` is another
    /// kind of record or malformed.
    pub fn from_record(rec: &Record) -> Option<Self> {
        if !is_running_xacts(rec) {
            return None;
        }
        let next: [u8; 8] = rec.main.get(..8)?.try_into().ok()?;
        let count: [u8; 4] = rec.main.get(8..12)?.try_into().ok()?;
        let count = u32::from_le_bytes(count) as usize;
        let (chunks, rest) = rec.main.get(12..)?.as_chunks::<8>();
        if chunks.len() != count || !rest.is_empty() {
            return None;
        }
        let next_xid = Xid(u64::from_le_bytes(next));
        let xids: Vec<Xid> = chunks.iter().map(|b| Xid(u64::from_le_bytes(*b))).collect();
        let ordered = xids.windows(2).all(|w| w[0] < w[1]);
        if !ordered || xids.last().is_some_and(|&x| x >= next_xid) {
            return None;
        }
        Some(Self { next_xid, xids })
    }
}

/// Whether `rec` is a running-transactions record.
pub fn is_running_xacts(rec: &Record) -> bool {
    rec.rmgr == RmgrId::Xact && rec.info == xact_info::RUNNING_XACTS
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_round_trip() {
        for xids in [vec![], vec![Xid(7)], vec![Xid(3), Xid(9), Xid(40)]] {
            let r = RunningXacts {
                next_xid: Xid(41),
                xids,
            };
            let rec = r.to_record();
            assert!(is_running_xacts(&rec));
            assert!(rec.blocks.is_empty());
            assert!(!rec.xid.is_valid(), "belongs to no transaction");
            assert_eq!(RunningXacts::from_record(&rec), Some(r));
        }
    }

    #[test]
    fn oldest_is_the_first_running_or_the_next_xid() {
        let mut r = RunningXacts {
            next_xid: Xid(41),
            xids: vec![Xid(3), Xid(9)],
        };
        assert_eq!(r.oldest(), Xid(3));
        r.xids.clear();
        assert_eq!(r.oldest(), Xid(41));
    }

    #[test]
    fn malformed_records_are_rejected() {
        let good = RunningXacts {
            next_xid: Xid(41),
            xids: vec![Xid(3), Xid(9)],
        };
        let mut rec = good.to_record();
        rec.main.pop();
        assert_eq!(RunningXacts::from_record(&rec), None, "short");
        let mut rec = good.to_record();
        rec.main.extend([0; 8]);
        assert_eq!(RunningXacts::from_record(&rec), None, "count mismatch");
        let unordered = RunningXacts {
            next_xid: Xid(41),
            xids: vec![Xid(9), Xid(3)],
        };
        assert_eq!(RunningXacts::from_record(&unordered.to_record()), None);
        let beyond = RunningXacts {
            next_xid: Xid(9),
            xids: vec![Xid(9)],
        };
        assert_eq!(RunningXacts::from_record(&beyond.to_record()), None);
        let mut other = good.to_record();
        other.info = xact_info::COMMIT;
        assert_eq!(RunningXacts::from_record(&other), None);
    }
}
