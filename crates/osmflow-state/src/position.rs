//! Where a PBF file is in its replication stream: the sequence its data is up to, which an update continues from.

use osmflow::osc::{COMMIT_DELAY, Replication, Start, StateSource, plan};
use osmflow::{Header, Timestamp};
use tracing::{info, warn};

use crate::StateError;

/// Where a PBF file is in its replication stream, from [`replication_start`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicationStart {
    /// The base URL of the stream that continues the file, if known.
    pub url: Option<String>,
    /// The sequence of the last diff the file has, the one before the first an update applies.
    pub sequence: u64,
    /// The time of that sequence's state, if known.
    pub timestamp: Option<Timestamp>,
}

/// Finds the stream and sequence a PBF file with this `header` continues in.
///
/// `url` and `sequence` are what the caller gives, instead of what the header says: the stream's base URL, and the
/// sequence the file is up to. Without a sequence, the header's is used, which is exact for an extract. A planet
/// file's header gives only its timestamp, so then the sequence is found from it in `replication`, or checked
/// against it when given: the file has the changes made up to its timestamp, and a change can show in a diff up to
/// [`COMMIT_DELAY`] after it is made, so a sequence after the last diff before then is an error. An earlier sequence
/// only repeats changes the file has, which applying again changes nothing in the end, so it is only warned of.
/// `replication`, the stream `url` or the header names, is also how a header's sequence is checked when `url` names
/// another stream than the header's.
///
/// # Errors
/// If the sequence cannot be found, as the message says, or is later than the file has, or the stream cannot be read.
pub fn replication_start(
    header: &Header,
    url: Option<&str>,
    sequence: Option<u64>,
    replication: Option<&Replication>,
) -> Result<ReplicationStart, StateError> {
    let header_sequence = match header.replication_sequence.map(i64::cast_unsigned) {
        Some(h) if !same_url(url, header.replication_base_url.as_deref()) => {
            header_stream(h, header.replication_timestamp, replication)?
        }
        h => h,
    };
    let (sequence, timestamp) = start(
        sequence,
        header_sequence,
        header.replication_timestamp,
        replication,
    )?;
    Ok(ReplicationStart {
        url: url
            .map(str::to_owned)
            .or_else(|| header.replication_base_url.clone()),
        sequence,
        timestamp,
    })
}

/// Whether the stream is the one the header names: none other given, or the same URL.
fn same_url(given: Option<&str>, header_url: Option<&str>) -> bool {
    given.is_none_or(|u| Some(u) == header_url)
}

/// The header's sequence `h`, if it is of `replication`, another URL than the header's: a copy of the header's stream
/// has the header's time at `h`, or no state of it, as a directory of only the diffs after the file, and a stream not
/// given cannot say otherwise. Another stream's state at `h` has another time, and its sequence is found from the
/// file's time instead.
fn header_stream(
    h: u64,
    time: Option<Timestamp>,
    replication: Option<&Replication>,
) -> Result<Option<u64>, StateError> {
    let Some(r) = replication else {
        return Ok(Some(h));
    };
    Ok(match r.get(h)? {
        Some(state) if Some(state.timestamp) != time => None,
        _ => Some(h),
    })
}

/// The sequence the file is up to, and the time of its state.
///
/// An extract's header gives its sequence on its own stream (`header`), which is exact: a later one given would skip
/// changes and is an error. Without it, as for a planet file, it is found or checked in the stream from the file's
/// timestamp: the file has the changes made up to then, and a change can show in a diff up to [`COMMIT_DELAY`] after
/// it is made, so a sequence after the last diff before then is an error. An earlier sequence only repeats changes the
/// file has, which applying again changes nothing in the end, so it is only warned of.
fn start(
    given: Option<u64>,
    header: Option<u64>,
    file_time: Option<Timestamp>,
    replication: Option<&Replication>,
) -> Result<(u64, Option<Timestamp>), StateError> {
    // The last sequence the file is known to have, and its state's time
    let bound = match (header, replication, file_time) {
        (Some(h), ..) => Some((h, file_time)),
        (None, Some(r), Some(at)) => {
            let sources: [&dyn StateSource; 1] = [r];
            let first = plan(&sources, Start::Snapshot { at }, None)?
                .first()
                .map(|s| s.from);
            let since = first.map_or_else(|| r.state(), Ok)?;
            Some((since.sequence, Some(since.timestamp)))
        }
        (None, ..) => None,
    };
    match (given, bound) {
        (None, Some((b, time))) => {
            if header.is_none() {
                info!(sequence = b, "found the file's sequence from its timestamp");
            }
            Ok((b, time))
        }
        (Some(g), Some((b, time))) if g == b => Ok((g, time)),
        (Some(g), Some((b, _))) if g > b => Err(StateError::input(match header {
            Some(_) => format!(
                "the header says the file is up to diff {b}, so diffs {} to {g} would be skipped; give sequence \
                 {b} or earlier",
                b + 1
            ),
            None => format!(
                "the file has the changes made up to {}, and a change can show in a diff {} minutes after it is \
                 made, so diffs {} to {g} may have changes it does not have; give sequence {b} or earlier",
                file_time.unwrap_or_default(),
                COMMIT_DELAY.as_secs() / 60,
                b + 1,
            ),
        })),
        (Some(g), bound) => {
            if let Some((b, _)) = bound {
                warn!(
                    "sequence {g} is {} diffs before the file's {b}: until they are applied, the database has older \
                     versions of the objects they change, and nodes they move add to their ways' minor",
                    b - g
                );
            }
            let time = replication
                .map(|r| r.sequence_state(g))
                .transpose()?
                .map(|s| s.timestamp);
            Ok((g, time))
        }
        (None, None) => Err(StateError::input(if file_time.is_some() {
            "the header gives no replication sequence; give the replication stream, to find it from the file's \
             timestamp, or the sequence"
        } else {
            "the header gives neither a replication sequence nor a timestamp; give the sequence"
        })),
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::Path;

    use super::*;

    /// A stream whose diffs 1705 to 1709 are at 20:08, 20:14, 20:20, 20:21:01 and 20:22.
    fn stream(dir: &Path) -> Replication {
        let times = ["20:08:00", "20:14:00", "20:20:00", "20:21:01", "20:22:00"];
        fs::create_dir_all(dir.join("000/001")).unwrap();
        for (n, time) in (705..).zip(times) {
            let state = format!(
                "sequenceNumber={}\ntimestamp=2025-04-23T{}Z\n",
                1000 + n,
                time.replace(':', "\\:")
            );
            fs::write(dir.join(format!("000/001/{n}.state.txt")), &state).unwrap();
            if n == 709 {
                fs::write(dir.join("state.txt"), &state).unwrap();
            }
        }
        Replication::local(dir)
    }

    #[test]
    fn the_sequence_is_found_or_checked() {
        let dir = tempfile::tempdir().unwrap();
        let r = stream(dir.path());
        let at = |t: &str| format!("2025-04-23T{t}Z").parse::<Timestamp>().unwrap();
        let made = Some(at("20:21:01"));
        // As the header gives it, given again or not, without reading the stream; a later one is an error
        assert_eq!(start(None, Some(1708), made, None).unwrap(), (1708, made));
        assert_eq!(
            start(Some(1708), Some(1708), made, Some(&r)).unwrap(),
            (1708, made)
        );
        let err = start(Some(1709), Some(1708), made, Some(&r))
            .unwrap_err()
            .to_string();
        assert!(err.contains("give sequence 1708"), "{err}");
        assert_eq!(
            start(Some(1707), Some(1708), made, Some(&r)).unwrap(),
            (1707, Some(at("20:20:00")))
        );
        // From the file's time: changes made after 20:15:01 can be in diff 1707
        let found = (1706, Some(at("20:14:00")));
        assert_eq!(start(None, None, made, Some(&r)).unwrap(), found);
        assert_eq!(start(Some(1706), None, made, Some(&r)).unwrap(), found);
        let err = start(Some(1708), None, made, Some(&r))
            .unwrap_err()
            .to_string();
        assert!(err.contains("diffs 1707 to 1708"), "{err}");
        start(None, None, made, None).unwrap_err();
        assert_eq!(start(Some(1708), None, None, None).unwrap(), (1708, None));
    }

    #[test]
    fn a_copy_of_the_headers_stream_keeps_its_sequence() {
        let dir = tempfile::tempdir().unwrap();
        let r = stream(dir.path());
        let at = |t: &str| Some(format!("2025-04-23T{t}Z").parse::<Timestamp>().unwrap());
        // The same time at 1708, or no state of 1710: the header's stream; another time at 1708: another stream
        assert_eq!(
            header_stream(1708, at("20:21:01"), Some(&r)).unwrap(),
            Some(1708)
        );
        assert_eq!(
            header_stream(1710, at("20:23:00"), Some(&r)).unwrap(),
            Some(1710)
        );
        assert_eq!(header_stream(1708, at("20:30:00"), Some(&r)).unwrap(), None);
    }
}
