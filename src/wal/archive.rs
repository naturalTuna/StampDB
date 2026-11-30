//! The WAL archive (DESIGN r16): a directory of complete segment files,
//! named as in the data directory (`TTTTTTTTSSSSSSSSSSSSSSSS`), and
//! timeline history files (`TTTTTTTT.history`, r22).
//!
//! It is a plain directory accessed with buffered I/O, separate from the
//! [`StorageBackend`](crate::storage::backend::StorageBackend) of the data
//! directory: it is usually another file system (or a mount of remote
//! storage). A file is written under a temporary name, synced, and renamed,
//! so a crash never leaves a partial segment under a segment's name.

use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use crate::storage::backend::FileKey;

/// An archive directory.
#[derive(Debug, Clone)]
pub struct ArchiveDir {
    dir: PathBuf,
}

impl ArchiveDir {
    /// Opens an archive, creating the directory if needed.
    pub fn open(dir: impl AsRef<Path>) -> io::Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        Ok(Self { dir })
    }

    pub fn path(&self) -> &Path {
        &self.dir
    }

    fn file(&self, timeline: u32, segno: u64) -> PathBuf {
        self.dir.join(FileKey::wal_name(timeline, segno))
    }

    /// Whether the archive has the segment with the expected size.
    pub fn has(&self, timeline: u32, segno: u64, size: u64) -> io::Result<bool> {
        match fs::metadata(self.file(timeline, segno)) {
            Ok(m) => Ok(m.len() == size),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Stores a segment durably (replacing an existing file).
    pub fn put(&self, timeline: u32, segno: u64, data: &[u8]) -> io::Result<()> {
        self.put_file(&FileKey::wal_name(timeline, segno), data)
    }

    /// Stores the history file of `timeline` durably.
    pub fn put_history(&self, timeline: u32, text: &str) -> io::Result<()> {
        self.put_file(&FileKey::history_name(timeline), text.as_bytes())
    }

    /// The history file of `timeline`, if the archive has it.
    pub fn get_history(&self, timeline: u32) -> io::Result<Option<String>> {
        match fs::read_to_string(self.dir.join(FileKey::history_name(timeline))) {
            Ok(s) => Ok(Some(s)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn put_file(&self, name: &str, data: &[u8]) -> io::Result<()> {
        let tmp = self.dir.join(format!(".{name}.tmp"));
        {
            let mut f = File::create(&tmp)?;
            f.write_all(data)?;
            f.sync_all()?;
        }
        fs::rename(&tmp, self.dir.join(name))?;
        File::open(&self.dir)?.sync_all()
    }

    /// Reads a segment into `buf` (exactly its length). `Ok(false)` if the
    /// archive does not have it with that size.
    pub fn get(&self, timeline: u32, segno: u64, buf: &mut [u8]) -> io::Result<bool> {
        if !self.has(timeline, segno, buf.len() as u64)? {
            return Ok(false);
        }
        File::open(self.file(timeline, segno))?.read_exact(buf)?;
        Ok(true)
    }

    /// The highest timeline of any segment or history file in the
    /// archive.
    pub fn max_timeline(&self) -> io::Result<Option<u32>> {
        let mut max = None;
        for entry in fs::read_dir(&self.dir)? {
            let entry = entry?;
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            let tl = FileKey::parse_wal_name(&name)
                .map(|(tl, _)| tl)
                .or_else(|| FileKey::parse_history_name(&name));
            max = max.max(tl);
        }
        Ok(max)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn put_get_and_timelines() {
        let t = tempfile::tempdir().unwrap();
        let a = ArchiveDir::open(t.path().join("arch")).unwrap();
        assert_eq!(a.max_timeline().unwrap(), None);
        let seg = vec![7u8; 8192];
        a.put(1, 3, &seg).unwrap();
        a.put(2, 4, &seg).unwrap();
        assert!(a.has(1, 3, 8192).unwrap());
        assert!(!a.has(1, 3, 4096).unwrap());
        assert!(!a.has(1, 4, 8192).unwrap());
        let mut buf = vec![0u8; 8192];
        assert!(a.get(1, 3, &mut buf).unwrap());
        assert_eq!(buf, seg);
        assert!(!a.get(1, 5, &mut buf).unwrap());
        assert_eq!(a.max_timeline().unwrap(), Some(2));
        assert_eq!(a.get_history(3).unwrap(), None);
        a.put_history(3, "2\t0/10\tx\n").unwrap();
        assert_eq!(a.get_history(3).unwrap().as_deref(), Some("2\t0/10\tx\n"));
        assert_eq!(a.max_timeline().unwrap(), Some(3));
        // No temporary files are left behind.
        assert_eq!(fs::read_dir(a.path()).unwrap().count(), 3);
    }
}
