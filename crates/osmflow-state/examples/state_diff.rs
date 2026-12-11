//! Compares two states' `state.redb` files entry by entry: `cargo run --release --example state_diff -- <dir A> <dir B>`.
//!
//! Every table of the files is read in key order, and each key and value is compared. The `meta` table is compared
//! except for the keys that hold an import's own identity. The exit code is 1 if anything differs.

#![expect(
    clippy::print_stdout,
    clippy::print_stderr,
    reason = "a command line tool"
)]

use std::env;
use std::path::Path;
use std::process::ExitCode;

use redb::{Database, ReadableDatabase as _, ReadableTable as _, TableDefinition};

/// Entries of the `meta` table that differ between imports of the same file: the state's random identity.
const IDENTITY: &[&str] = &["id"];

const TABLES: [&str; 5] = [
    "ways",
    "relations",
    "tagged_nodes",
    "node_ways",
    "member_relations",
];

type Blocks = TableDefinition<'static, u64, &'static [u8]>;

fn open(dir: &Path) -> Result<Database, redb::Error> {
    Ok(Database::open(dir.join("state.redb"))?)
}

/// Compares table `name`; returns the number of entries that differ or are missing from either side.
fn compare_blocks(a: &Database, b: &Database, name: &'static str) -> Result<u64, redb::Error> {
    let (ra, rb) = (a.begin_read()?, b.begin_read()?);
    let def: Blocks = TableDefinition::new(name);
    let (ta, tb) = (ra.open_table(def), rb.open_table(def));
    let (ta, tb) = match (ta, tb) {
        (Ok(ta), Ok(tb)) => (ta, tb),
        (
            Err(redb::TableError::TableDoesNotExist(_)),
            Err(redb::TableError::TableDoesNotExist(_)),
        ) => {
            println!("{name}: absent in both");
            return Ok(0);
        }
        _ => {
            println!("{name}: in only one of the files");
            return Ok(1);
        }
    };
    let (mut ia, mut ib) = (ta.iter()?, tb.iter()?);
    let (mut same, mut different) = (0_u64, 0_u64);
    loop {
        match (ia.next().transpose()?, ib.next().transpose()?) {
            (None, None) => break,
            (Some((ka, va)), Some((kb, vb))) => {
                if ka.value() == kb.value() && va.value() == vb.value() {
                    same += 1;
                } else {
                    different += 1;
                    if different <= 5 {
                        println!("{name}: key {} differs from key {}", ka.value(), kb.value());
                    }
                }
            }
            (a, b) => {
                different += 1;
                println!(
                    "{name}: one table ends first (a more: {}, b more: {})",
                    a.is_some(),
                    b.is_some()
                );
                break;
            }
        }
    }
    println!("{name}: {same} entries equal, {different} different");
    Ok(different)
}

/// Compares the `meta` tables without the identity.
fn compare_meta(a: &Database, b: &Database) -> Result<u64, redb::Error> {
    let def: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");
    let entries = |db: &Database| -> Result<Vec<(String, Vec<u8>)>, redb::Error> {
        let table = db.begin_read()?.open_table(def)?;
        let mut out = Vec::new();
        for entry in table.iter()? {
            let (k, v) = entry?;
            out.push((k.value().to_owned(), v.value().to_vec()));
        }
        Ok(out)
    };
    let (ea, eb) = (entries(a)?, entries(b)?);
    let mut different = 0;
    if ea.iter().map(|e| &e.0).ne(eb.iter().map(|e| &e.0)) {
        println!("meta: the keys differ");
        different += 1;
    }
    for ((k, va), (_, vb)) in ea.iter().zip(&eb) {
        if va != vb {
            let ignored = IDENTITY.contains(&k.as_str());
            println!("meta: {k} differs ({} bytes), ignored: {ignored}", va.len());
            different += u64::from(!ignored);
        }
    }
    println!("meta: {} entries, {different} different", ea.len());
    Ok(different)
}

fn main() -> Result<ExitCode, redb::Error> {
    let args: Vec<String> = env::args().skip(1).collect();
    let [a, b] = args.as_slice() else {
        eprintln!("usage: state_diff <state dir A> <state dir B>");
        return Ok(ExitCode::from(2));
    };
    let (a, b) = (open(Path::new(a))?, open(Path::new(b))?);
    let mut different = compare_meta(&a, &b)?;
    for name in TABLES {
        different += compare_blocks(&a, &b, name)?;
    }
    println!("{different} entries differ");
    Ok(ExitCode::from(u8::from(different > 0)))
}
