//! `osmflow state`: a complete current copy of OpenStreetMap's topology in a directory, imported from a PBF file.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result};
use osmflow::osc::Replication;
use osmflow::{PbfReader, Timestamp};
use osmflow_state::{ImportOpts, Position, State, StateBuilder};

use crate::input::fetch;
use crate::output::out;

#[derive(Debug, clap::Args)]
pub struct Args {
    #[command(subcommand)]
    command: Command,
}

/// Where an import's replication position comes from, when its header does not say or is not to be believed.
#[derive(Debug, clap::Args)]
pub struct Start {
    /// The replication stream that continues the file, instead of the one its header names.
    #[arg(long, value_name = "URL")]
    pub replication: Option<String>,
    /// The stream's sequence the file is up to, instead of the one its header gives or its timestamp finds; a
    /// later one, which would skip changes, is an error.
    #[arg(long, value_name = "SEQ")]
    pub sequence: Option<u64>,
    /// Where to keep the stream's state files read to find the sequence; `<dir>/replication` by default.
    #[arg(long, value_name = "DIR")]
    pub cache: Option<PathBuf>,
}

impl Start {
    /// The stream an import of `pbf` continues, which finds the file's sequence when its header gives none: the
    /// `--replication` one, or the URL the header names; none if there is neither. A server is read through the
    /// cache, in `dir` by default.
    pub fn stream(&self, pbf: &Path, dir: &Path) -> Result<Option<Replication>> {
        let url = match &self.replication {
            Some(url) => Some(url.clone()),
            None => PbfReader::open(pbf)?.header().replication_base_url.clone(),
        };
        url.map(|url| stream(&url, dir, self.cache.as_deref()))
            .transpose()
    }
}

#[derive(Debug, clap::Subcommand)]
enum Command {
    /// Makes the state in a directory from a PBF file, replacing the state that is there.
    ///
    /// The file must be sorted by type and ID, as published files are. A Geofabrik extract's header names its
    /// replication stream and sequence. For a planet file, give the stream: the sequence is found from the file's
    /// timestamp, 6 minutes before it, as a change can show in a diff that long after it is made.
    Import {
        /// The state's directory, with `nodes.cache` and `state.redb`.
        #[arg(long, value_name = "DIR")]
        dir: PathBuf,
        /// The PBF file.
        pbf: PathBuf,
        /// Keep no tags or metadata of ways, relations and nodes, which makes the state smaller and faster.
        #[arg(long)]
        no_tags: bool,
        #[command(flatten)]
        start: Start,
    },
    /// Shows where the state is: its replication position, identity and revision, and whether it keeps tags.
    Status {
        /// The state's directory.
        #[arg(long, value_name = "DIR")]
        dir: PathBuf,
    },
}

pub fn run(args: &Args) -> Result<()> {
    match &args.command {
        Command::Import {
            dir,
            pbf,
            no_tags,
            start,
        } => {
            let opts = ImportOpts {
                tags: !*no_tags,
                replication_url: start.replication.clone(),
                sequence: start.sequence,
            };
            let stream = start.stream(pbf, dir)?;
            let s = StateBuilder::import(dir, pbf, stream.as_ref(), &opts)
                .with_context(|| format!("importing {}", pbf.display()))?;
            imported([s.nodes, s.tagged_nodes, s.ways, s.relations])?;
        }
        Command::Status { dir } => {
            let state = State::open(dir).with_context(|| format!("opening {}", dir.display()))?;
            let at = state.position()?;
            out(format_args!(
                "position  {}",
                position(at.revision, at.sequence, at.timestamp, at.url.as_deref())
            ))?;
            out(format_args!("identity  {}", at.id))?;
            out(format_args!(
                "tags      {}",
                if state.tags() { "on" } else { "off" }
            ))?;
            out(format_args!("batch     {}", pending(&state, &at)))?;
        }
    }
    Ok(())
}

/// Says what an import brought in: its nodes, tagged nodes, ways and relations.
pub fn imported([nodes, tagged, ways, relations]: [u64; 4]) -> Result<()> {
    out(format_args!(
        "imported {nodes} nodes: {tagged} tagged, {ways} ways, {relations} relations"
    ))
}

/// Whether the state has a batch left half done, as a line of the status.
fn pending(state: &State, at: &Position) -> String {
    if state.pending() {
        format!(
            "pending: the next update finishes revision {}",
            at.revision + 1
        )
    } else {
        "none pending".to_owned()
    }
}

/// A place in a replication stream: `revision 13, sequence 5000 at 2026-11-01T00:00:00Z of https://…`.
pub fn position(
    revision: u64,
    sequence: u64,
    timestamp: Option<Timestamp>,
    url: Option<&str>,
) -> String {
    let mut line = format!("revision {revision}, sequence {sequence}");
    if let Some(t) = timestamp {
        write!(line, " at {t}").expect("a String takes any text");
    }
    write!(line, " of {}", url.unwrap_or("no stream")).expect("a String takes any text");
    line
}

/// The stream at `url`: a server read through `cache` (`<dir>/replication` by default), or a directory.
pub fn stream(url: &str, dir: &Path, cache: Option<&Path>) -> Result<Replication> {
    if url.starts_with("http://") || url.starts_with("https://") {
        let cache = cache.map_or_else(|| dir.join("replication"), Path::to_path_buf);
        Ok(Replication::remote(url, cache, fetch(url)?))
    } else {
        Ok(Replication::local(Path::new(url)))
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser as _;
    use osmflow_state::State;

    use super::*;

    /// The fixture, whose header gives replication sequence 1708.
    const PBF: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../osmflow/fixtures/osmpbfreader/clipperton.osm.pbf"
    );

    #[derive(clap::Parser)]
    struct Cli {
        #[command(flatten)]
        args: Args,
    }

    fn state(args: &[&str]) {
        run(&Cli::try_parse_from(["state"].iter().chain(args))
            .unwrap()
            .args)
        .unwrap();
    }

    #[test]
    fn import_and_status() {
        let dir = tempfile::tempdir().unwrap();
        let (with, without) = (dir.path().join("with"), dir.path().join("without"));
        for (to, extra) in [(&with, &[][..]), (&without, &["--no-tags"][..])] {
            let to = to.to_str().unwrap();
            state(&[&["import", PBF, "--dir", to][..], extra].concat());
            state(&["status", "--dir", to]);
        }
        for (to, tags) in [(&with, true), (&without, false)] {
            let state = State::open(to).unwrap();
            let at = state.position().unwrap();
            assert_eq!((state.tags(), at.sequence, at.revision), (tags, 1708, 1));
            assert!(!state.pending());
        }
    }

    #[test]
    fn positions_read_as_a_line() {
        assert_eq!(
            position(2, 1709, None, None),
            "revision 2, sequence 1709 of no stream"
        );
        assert_eq!(
            position(2, 1709, Some(Timestamp::from_millis(0)), Some("https://x")),
            "revision 2, sequence 1709 at 1970-01-01T00:00:00Z of https://x"
        );
    }
}
