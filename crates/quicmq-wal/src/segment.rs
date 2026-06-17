//! Segment file naming and directory scanning.
//!
//! Segments are named `{id:016x}.wal` — a zero-padded 16-hex-digit segment id
//! with a `.wal` extension. The id is monotonically increasing; reading all
//! segments in ascending id order reconstructs the full message stream in
//! publish order.

use std::path::{Path, PathBuf};

use tokio::fs;

use crate::error::WalError;

/// A monotonically increasing segment identifier.
pub type SegmentId = u64;

/// The WAL format version this build writes and reads.
///
/// Every segment file begins with a single version byte. Phase 5 introduced the
/// per-entry `content_type` and `priority` fields, bumping the format from
/// version 1 (`0x01`, Phase 2–4) to version 2 (`0x02`). A reader that opens a
/// segment whose first byte is anything other than [`WAL_FORMAT_VERSION`]
/// returns [`WalError::UnsupportedVersion`].
pub const WAL_FORMAT_VERSION: u8 = 0x02;

/// Returns the file name for `segment_id`, e.g. `000000000000000a.wal`.
pub fn segment_file_name(segment_id: SegmentId) -> String {
    format!("{segment_id:016x}.wal")
}

/// Returns the full path of `segment_id` inside `dir`.
pub fn segment_path(dir: &Path, segment_id: SegmentId) -> PathBuf {
    dir.join(segment_file_name(segment_id))
}

/// Parses a segment id from a file name, returning `None` for non-segment names.
///
/// A `.wal` file whose stem is exactly 16 hex digits parses; anything else
/// (wrong extension, wrong length, non-hex) is rejected so callers can decide
/// whether to ignore or error on stray files.
fn parse_segment_name(name: &str) -> Option<SegmentId> {
    let stem = name.strip_suffix(".wal")?;
    if stem.len() != 16 {
        return None;
    }
    u64::from_str_radix(stem, 16).ok()
}

/// Scans `dir` for segment files and returns their ids in ascending order.
///
/// The directory is created if it does not exist. A file ending in `.wal` whose
/// stem is not a valid 16-hex-digit id is reported as
/// [`WalError::BadSegmentName`] rather than silently skipped; files without a
/// `.wal` extension are ignored entirely.
///
/// # Errors
///
/// Returns [`WalError::OpenDir`] if the directory cannot be created or read, or
/// [`WalError::BadSegmentName`] for a malformed `.wal` file name.
pub async fn scan_segments(dir: &Path) -> Result<Vec<SegmentId>, WalError> {
    fs::create_dir_all(dir)
        .await
        .map_err(|source| WalError::OpenDir {
            path: dir.to_path_buf(),
            source,
        })?;

    let mut read_dir = fs::read_dir(dir)
        .await
        .map_err(|source| WalError::OpenDir {
            path: dir.to_path_buf(),
            source,
        })?;

    let mut ids = Vec::new();
    while let Some(entry) = read_dir.next_entry().await? {
        let file_name = entry.file_name();
        let name = file_name.to_string_lossy();
        if !name.ends_with(".wal") {
            continue;
        }
        match parse_segment_name(&name) {
            Some(id) => ids.push(id),
            None => return Err(WalError::BadSegmentName(name.into_owned())),
        }
    }
    ids.sort_unstable();
    Ok(ids)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_zero_padded_hex() {
        assert_eq!(segment_file_name(0), "0000000000000000.wal");
        assert_eq!(segment_file_name(10), "000000000000000a.wal");
        assert_eq!(segment_file_name(0xABCDEF), "0000000000abcdef.wal");
    }

    #[test]
    fn parse_accepts_valid_and_rejects_invalid() {
        assert_eq!(parse_segment_name("0000000000000000.wal"), Some(0));
        assert_eq!(parse_segment_name("000000000000000a.wal"), Some(10));
        assert_eq!(parse_segment_name("short.wal"), None);
        assert_eq!(parse_segment_name("0000000000000000.txt"), None);
        assert_eq!(parse_segment_name("zzzzzzzzzzzzzzzz.wal"), None);
    }
}
