//! Storage-independent snapshot repositories and the local object implementation.

use std::{io, path::PathBuf};

use spacetimedb_fs_utils::dir_trie::DirTrie;
use spacetimedb_table::tiered::ObjectKey;

/// Reads snapshot objects while preserving the distinction between pages and blobs.
/// Reconstruction verifies their contents against the manifest.
pub trait SnapshotObjectReader {
    /// Return the uncompressed bytes and the number of bytes stored.
    fn read_object(&self, key: ObjectKey) -> io::Result<(Vec<u8>, u64)>;

    /// Optional local path for error diagnostics.
    fn source(&self) -> Option<PathBuf> {
        None
    }
}

impl SnapshotObjectReader for DirTrie {
    fn read_object(&self, key: ObjectKey) -> io::Result<(Vec<u8>, u64)> {
        let size = self.file_path(key.as_bytes()).metadata()?.len();
        let bytes = self.read_entry(key.as_bytes())?;

        Ok((bytes, size))
    }

    fn source(&self) -> Option<PathBuf> {
        Some(self.root().to_path_buf())
    }
}

#[cfg(test)]
mod tests;
