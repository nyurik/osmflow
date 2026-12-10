//! Writers of the files that osmflow's tests read: protobuf messages, PBF files and the files of a replication stream.
//! They take plain data and write the bytes as the formats say, so a test can build the file it needs, bad ones too.

use std::fs;
use std::path::Path;

use osmflow::varint;

mod fixtures;
pub mod scenario;
pub use fixtures::*;

/// A protobuf message being written.
#[derive(Default)]
pub struct Msg(pub Vec<u8>);

impl Msg {
    /// Appends a number as a varint, outside any field.
    pub fn varint(&mut self, v: u64) {
        varint::write(&mut self.0, v);
    }

    /// Field `field`, a varint.
    pub fn uint(&mut self, field: u32, v: u64) -> &mut Self {
        self.varint(u64::from(field << 3));
        self.varint(v);
        self
    }

    /// Field `field`, a signed number as the 64 bits of its two's complement.
    pub fn int(&mut self, field: u32, v: i64) -> &mut Self {
        self.uint(field, v.cast_unsigned())
    }

    /// Field `field`, a zigzag-encoded signed number.
    pub fn sint(&mut self, field: u32, v: i64) -> &mut Self {
        self.uint(field, varint::zigzag(v))
    }

    /// Field `field`, length-delimited bytes.
    pub fn bytes(&mut self, field: u32, b: &[u8]) -> &mut Self {
        self.varint(u64::from(field << 3 | 2));
        self.varint(b.len() as u64);
        self.0.extend_from_slice(b);
        self
    }

    /// Field `field`, a message.
    pub fn msg(&mut self, field: u32, m: &Self) -> &mut Self {
        self.bytes(field, &m.0)
    }

    /// Field `field`, a packed array of varints.
    pub fn packed(&mut self, field: u32, values: &[u64]) -> &mut Self {
        let mut p = Self::default();
        for &v in values {
            p.varint(v);
        }
        self.bytes(field, &p.0)
    }

    /// The same values, one varint field each: the unpacked form, which the format allows for a packed field.
    pub fn unpacked(&mut self, field: u32, values: &[u64]) -> &mut Self {
        for &v in values {
            self.uint(field, v);
        }
        self
    }
}

/// Delta-coded, zigzag-encoded values, as a PBF file packs IDs and coordinates.
#[must_use]
pub fn deltas(values: &[i64]) -> Vec<u64> {
    let mut prev = 0_i64;
    values
        .iter()
        .map(|&v| {
            let d = v.wrapping_sub(prev);
            prev = v;
            varint::zigzag(d)
        })
        .collect()
}

/// A `Blob` of `data` that is not compressed.
#[must_use]
pub fn raw_blob(data: &[u8]) -> Msg {
    let mut b = Msg::default();
    b.bytes(1, data).uint(2, data.len() as u64);
    b
}

/// A PBF file: each blob framed with its 4-byte length and `BlobHeader` of the type `kind`, `OSMHeader` or `OSMData`.
///
/// # Panics
/// If a header is longer than a `u32` can say.
#[must_use]
pub fn file(blobs: &[(&str, Msg)]) -> Vec<u8> {
    let mut out = Vec::new();
    for (kind, blob) in blobs {
        let mut header = Msg::default();
        header
            .bytes(1, kind.as_bytes())
            .uint(3, blob.0.len() as u64);
        out.extend_from_slice(&u32::try_from(header.0.len()).unwrap().to_be_bytes());
        out.extend_from_slice(&header.0);
        out.extend_from_slice(&blob.0);
    }
    out
}

/// The text of the `state.txt` of replication sequence `sequence`, a minute after the one before it, within an hour.
#[must_use]
pub fn state_text(sequence: u64) -> String {
    format!(
        "#Sun Nov 08 08:00:47 UTC 2026\nsequenceNumber={sequence}\ntimestamp=2026-11-08T08\\:{:02}\\:00Z\n",
        sequence % 60
    )
}

/// Writes files, each a relative path and its content, into `dir`, making the directories.
///
/// # Panics
/// If a file cannot be written.
pub fn write_files(dir: &Path, files: &[(String, Vec<u8>)]) {
    for (path, data) in files {
        let path = dir.join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, data).unwrap();
    }
}
