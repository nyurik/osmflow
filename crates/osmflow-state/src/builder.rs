//! Filling a new state from a PBF file.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::Instant;
use std::{fs, io};

use crossbeam_channel::{Receiver, Sender, bounded};

use osmflow::nodes::PagedStore;
use osmflow::nodes::prelude::*;
use osmflow::osc::Replication;
use osmflow::{AreaRules, Block, PbfReader, Select};
use redb::{Database, Durability, WriteTransaction};
use tracing::info;

use crate::blocks::{Blocks, Staged};
use crate::files::{ID_KEY, NODES_FILE, STATE_FILE, ensure_unused, random_id, remove_node_file};
use crate::meta::{self, Meta, Position};
use crate::reader::{MEMBER_RELATIONS, NODE_WAYS, NODES, RELATIONS, WAYS};
use crate::records::{
    Record, Records, member_key, meta_of, node_payload, relation_is_area, relation_payload,
    way_payload,
};
use crate::sort::{Sorter, env_limits};
use crate::update::way_pairs;
use crate::{ReplicationStart, StateStoreError, replication_start};

/// The revision of the imported data.
const IMPORT_REVISION: u64 = 1;
/// Bytes of records written in one commit while importing, at least.
const COMMIT_BYTES: usize = 256 << 20;
/// Blocks' records waiting for the thread that writes them: when it falls behind, pushing waits.
const WRITE_QUEUE: usize = 32;
/// The width of the key ranges that the pairs of ways through nodes are partitioned in, as a power of 2: 16 Mi nodes,
/// so about a thousand ranges for the planet.
const NODE_RANGE_SHIFT: u32 = 24;
/// The same for the relations that have members, whose keys are 4 times their IDs.
const MEMBER_RANGE_SHIFT: u32 = 26;

/// How to import.
#[derive(Debug, Clone)]
pub struct ImportOpts {
    /// Whether to keep the tags and metadata of ways, relations and tagged nodes, which a consumer that only needs
    /// geometry does not. On by default. The version, time, changeset and user of an object are kept with its tags.
    pub tags: bool,
    /// The URL of the replication stream that continues the file, kept for updates, instead of the one its header
    /// names.
    pub replication_url: Option<String>,
    /// The stream's sequence the file is up to, instead of the one its header gives. Without either, it is found from
    /// the file's timestamp in the stream, as for a planet file; see [`replication_start`].
    pub sequence: Option<u64>,
}

impl Default for ImportOpts {
    fn default() -> Self {
        Self {
            tags: true,
            replication_url: None,
            sequence: None,
        }
    }
}

/// What an import loaded.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ImportStats {
    /// Nodes in the node file.
    pub nodes: u64,
    /// Nodes with tags, whose tags are kept; none when the state does not keep tags.
    pub tagged_nodes: u64,
    /// Ways.
    pub ways: u64,
    /// Relations.
    pub relations: u64,
}

/// The write transaction of the records, if one is open, and the bytes written in it.
#[derive(Default)]
struct Writer {
    txn: Option<WriteTransaction>,
    bytes: usize,
}

/// The staged records of a block's nodes, ways and relations, with the tables they go into.
type Bundle = [(&'static Blocks<Records>, Staged<Records>); 3];

/// What stopped the thread that writes records: the error, until the first caller takes it, and what it said, which
/// every caller after that gets.
struct Failure {
    message: String,
    error: Option<StateStoreError>,
}

/// The thread that writes the records of pushed blocks into `state.redb`, so that the threads that push do not wait
/// for the writes and the commits.
///
/// Dropping it stops the thread, which drops what it has not committed, and waits for it, so that the files are not
/// in use afterwards.
struct RecordWriter {
    queue: Option<Sender<Bundle>>,
    thread: Option<JoinHandle<Writer>>,
    /// Set to make the thread stop without writing what is queued.
    cancel: Arc<AtomicBool>,
    /// What stopped the thread, if it did. The first failure is kept: every later one reports it.
    failed: Arc<Mutex<Option<Failure>>>,
}

impl RecordWriter {
    fn spawn(db: &Arc<Database>, commit_bytes: usize) -> io::Result<Self> {
        let (queue, bundles) = bounded(WRITE_QUEUE);
        let failed = Arc::new(Mutex::new(None));
        let cancel = Arc::new(AtomicBool::new(false));
        let (db, slot, stop) = (Arc::clone(db), Arc::clone(&failed), Arc::clone(&cancel));
        let thread = thread::Builder::new()
            .name("osmflow-records".to_owned())
            .spawn(move || write_records(&db, &bundles, commit_bytes, &stop, &slot))?;
        Ok(Self {
            queue: Some(queue),
            thread: Some(thread),
            cancel,
            failed,
        })
    }

    /// Queues `bundle` to be written; an error if the thread has stopped.
    fn send(&self, bundle: Bundle) -> Result<(), StateStoreError> {
        match &self.queue {
            Some(queue) => queue.send(bundle).map_err(|_| self.error()),
            None => Err(self.error()),
        }
    }

    /// The failure that stopped the thread: the error itself for the first caller, and what it said for the others.
    fn error(&self) -> StateStoreError {
        let mut failed = self.failed.lock().unwrap_or_else(PoisonError::into_inner);
        match failed.as_mut() {
            Some(f) => f.error.take().unwrap_or_else(|| {
                io::Error::other(format!("writing the records failed: {}", f.message)).into()
            }),
            None => io::Error::other("the thread writing records stopped").into(),
        }
    }

    /// Waits for the thread to write what is queued and returns its writer, whose last transaction is not
    /// committed.
    ///
    /// # Errors
    /// If the thread failed or panicked, whenever it did.
    fn finish(mut self) -> Result<Writer, StateStoreError> {
        drop(self.queue.take());
        let writer = self
            .thread
            .take()
            .map(JoinHandle::join)
            .transpose()
            .map_err(|_| io::Error::other("the thread writing records panicked"))?;
        if self
            .failed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
        {
            return Err(self.error());
        }
        Ok(writer.unwrap_or_default())
    }
}

impl Drop for RecordWriter {
    fn drop(&mut self) {
        self.cancel.store(true, Ordering::Relaxed);
        drop(self.queue.take());
        if let Some(thread) = self.thread.take() {
            thread.join().ok();
        }
    }
}

/// Writes the bundles it receives, in the order it gets them, until the queue is closed, `cancel` is set, or a write
/// fails; returns the writer, whose last transaction is not committed.
fn write_records(
    db: &Database,
    bundles: &Receiver<Bundle>,
    commit_bytes: usize,
    cancel: &AtomicBool,
    failed: &Mutex<Option<Failure>>,
) -> Writer {
    let mut w = Writer::default();
    for bundle in bundles {
        if cancel.load(Ordering::Relaxed) {
            break;
        }
        if let Err(e) = w.write(db, &bundle, commit_bytes) {
            *failed.lock().unwrap_or_else(PoisonError::into_inner) = Some(Failure {
                message: e.to_string(),
                error: Some(e),
            });
            break;
        }
    }
    #[cfg(test)]
    if cancel.load(Ordering::Relaxed) {
        use std::time::Duration;

        use crate::tests::EXIT_DELAY_MS;
        // Lets a test see that dropping the builder waits for this thread
        thread::sleep(Duration::from_millis(EXIT_DELAY_MS.load(Ordering::Relaxed)));
    }
    w
}

impl Writer {
    /// Writes the records of a block, and commits if enough are written.
    fn write(
        &mut self,
        db: &Database,
        bundle: &Bundle,
        commit_bytes: usize,
    ) -> Result<(), StateStoreError> {
        for (table, staged) in bundle {
            self.bytes += staged.len();
            table.insert(self.txn(db)?, staged)?;
        }
        if self.bytes >= commit_bytes {
            self.commit()?;
        }
        Ok(())
    }

    /// The open transaction, begun if there is none: `redb` lets only one transaction write at a time, so the one
    /// before is committed first. It is committed without waiting for the disk: the import's last commit is the
    /// durable one.
    fn txn(&mut self, db: &Database) -> Result<&WriteTransaction, redb::Error> {
        let txn = if let Some(txn) = self.txn.take() {
            txn
        } else {
            let mut txn = db.begin_write()?;
            txn.set_durability(Durability::None)?;
            txn
        };
        Ok(self.txn.insert(txn))
    }

    /// Commits the open transaction, if there is one.
    fn commit(&mut self) -> Result<(), redb::Error> {
        self.bytes = 0;
        if let Some(txn) = self.txn.take() {
            txn.commit()?;
        }
        Ok(())
    }
}

/// Fills a new state. [`push`](Self::push) takes the blocks of a PBF file from any threads, so a caller can fill the
/// state during a pass of its own over the file, as it fills something else; [`import`](Self::import) reads the file
/// itself.
///
/// The order is: [`create`](Self::create), [`load_nodes`](Self::load_nodes) from the file, which must be sorted by
/// type and ID, a pass over its blocks that [`push`](Self::push)es each, and [`finish`](Self::finish). Without a file,
/// a builder made and finished gives an empty state at a replication position, which updates fill with creations.
pub struct StateBuilder {
    tags: bool,
    rules: AreaRules,
    start: ReplicationStart,
    id: i64,
    db: Arc<Database>,
    store: PagedStore,
    /// The thread that writes the records, started by the first push.
    writer: OnceLock<io::Result<RecordWriter>>,
    /// The bytes of records after which a commit is made.
    pub(crate) commit_bytes: usize,
    node_ways: Sorter,
    member_relations: Sorter,
    nodes: u64,
    /// The tagged nodes, ways and relations pushed.
    counts: [AtomicU64; 3],
}

impl StateBuilder {
    /// Starts a state in the directory `dir`, made if it is missing, replacing the state that is there, which was
    /// made at `start`, the place in the stream that its data is at. An update continues from it.
    ///
    /// # Errors
    /// If the directory or the files cannot be made. If a state that is there is open in another process or state,
    /// it is [`FilesError::InUse`](crate::FilesError::InUse), and nothing is removed.
    pub fn create(
        dir: impl AsRef<Path>,
        tags: bool,
        start: ReplicationStart,
    ) -> Result<Self, StateStoreError> {
        Self::create_with(dir.as_ref(), tags, start, env_limits())
    }

    /// [`create`](Self::create) with the limits of the sorts, or why they are not valid, which is found before the
    /// state that is there is touched.
    pub(crate) fn create_with(
        dir: &Path,
        tags: bool,
        start: ReplicationStart,
        limits: io::Result<[usize; 3]>,
    ) -> Result<Self, StateStoreError> {
        let limits = limits?;
        fs::create_dir_all(dir)?;
        ensure_unused(dir)?;
        remove_node_file(&dir.join(NODES_FILE))?;
        remove_file(&dir.join(STATE_FILE))?;
        let db = Database::create(dir.join(STATE_FILE))?;
        Ok(Self {
            tags,
            rules: AreaRules::default(),
            start,
            id: random_id(),
            writer: OnceLock::new(),
            commit_bytes: COMMIT_BYTES,
            db: Arc::new(db),
            store: PagedStore::open(dir.join(NODES_FILE))?,
            node_ways: Sorter::with_limits(dir, NODE_RANGE_SHIFT, limits),
            member_relations: Sorter::with_limits(dir, MEMBER_RANGE_SHIFT, limits),
            nodes: 0,
            counts: [const { AtomicU64::new(0) }; 3],
        })
    }

    /// The identity the new state has, which a sink that follows it stores with its revision ([`Batch::id`](crate::Batch::id)).
    #[must_use]
    pub fn id(&self) -> i64 {
        self.id
    }

    /// Loads the locations of the file's nodes into the node file, which must be done before the blocks are pushed:
    /// they are what [`nodes`](Self::nodes) gives a pass to resolve ways with. Returns their number.
    ///
    /// # Errors
    /// If the file cannot be read or is not sorted, or the node file cannot be written.
    pub fn load_nodes(&mut self, pbf: &PbfReader) -> Result<u64, StateStoreError> {
        let t = Instant::now();
        self.nodes = pbf.load_nodes(&mut self.store)?;
        self.store.preload()?;
        info!(
            nodes = self.nodes,
            secs = t.elapsed().as_secs_f32(),
            "loaded the nodes"
        );
        Ok(self.nodes)
    }

    /// The node file as loaded, for a pass over the file that resolves the locations of ways, as
    /// [`PbfReader::par_resolve`] does.
    #[must_use]
    pub fn nodes(&self) -> &PagedStore {
        &self.store
    }

    /// Adds the ways, relations and, if the state keeps tags, the tagged nodes of `block`. Blocks may come in any
    /// order and from any threads. Objects with negative IDs, which only editors' files have, are left out.
    ///
    /// An `Ok` does not mean that the records are written to `state.redb`: another thread writes them, a moment
    /// later. Its failure, such as a block's IDs that came twice or out of order, is the error of a later push, or of
    /// [`finish`](Self::finish), and may be about another block than the one pushed, or one pushed from another
    /// thread. Once the writing has failed, every push and `finish` is an error, the first of them with the cause.
    ///
    /// # Errors
    /// If `state.redb` or the sort's temporary files cannot be written, now or for an earlier block.
    pub fn push(&self, block: &Block) -> Result<(), StateStoreError> {
        let tags = self.tags;
        let rules = &self.rules;
        let (mut nodes, mut ways, mut relations) = (Vec::new(), Vec::new(), Vec::new());
        let (mut node_ways, mut members) = (Vec::new(), Vec::new());
        if tags {
            for n in block.nodes().filter(|n| n.id() >= 0 && n.tags().len() > 0) {
                let meta = meta_of(n.info());
                nodes.push(record(n.id(), node_payload(n.tags(), &meta)));
            }
        }
        for w in block.ways().filter(|w| w.id() >= 0) {
            let refs: Vec<i64> = w.refs().collect();
            let meta = meta_of(w.info());
            let details = tags.then(|| (w.tags(), &meta));
            let payload = way_payload(rules.is_area(w.tags()), refs.iter().copied(), details);
            ways.push(record(w.id(), payload));
            node_ways.extend(way_pairs(w.id(), &refs));
        }
        for r in block.relations().filter(|r| r.id() >= 0) {
            let meta = meta_of(r.info());
            let details = tags.then(|| (r.tags(), &meta));
            let payload = relation_payload(relation_is_area(r.tags()), r.members(), details);
            relations.push(record(r.id(), payload));
            members.extend(r.members().filter_map(|m| {
                Some((
                    member_key(m.kind, u64::try_from(m.id).ok()?),
                    r.id().cast_unsigned(),
                ))
            }));
        }
        for (count, records) in self.counts.iter().zip([&nodes, &ways, &relations]) {
            count.fetch_add(records.len() as u64, Ordering::Relaxed);
        }
        self.node_ways.extend(node_ways)?;
        self.member_relations.extend(members)?;

        let staged = [(&NODES, nodes), (&WAYS, ways), (&RELATIONS, relations)].map(
            |(table, mut records)| {
                records.sort_unstable();
                (table, Blocks::<Records>::stage(&records))
            },
        );
        let writer = self
            .writer
            .get_or_init(|| RecordWriter::spawn(&self.db, self.commit_bytes))
            .as_ref()
            .map_err(|e| io::Error::new(e.kind(), e.to_string()))?;
        writer.send(staged)
    }

    /// Finishes the state: waits for the records of the pushed blocks to be written, sorts and writes the pair indexes,
    /// and commits the files. The state is whole once this returns; before that, opening the directory is an error.
    ///
    /// # Errors
    /// If the writing of the records of any pushed block failed, which it reports even if a push did, and then
    /// commits nothing; or if the sort or a file fails.
    pub fn finish(mut self) -> Result<ImportStats, StateStoreError> {
        let t = Instant::now();
        let mut writer = match self.writer.into_inner() {
            Some(Ok(records)) => records.finish()?,
            Some(Err(e)) => return Err(e.into()),
            None => Writer::default(),
        };
        writer.commit()?;
        info!(secs = t.elapsed().as_secs_f32(), "committed the records");
        let pairs = NODE_WAYS.fill(&self.db, self.node_ways.finish(), |_| Ok(()))?;
        info!(
            pairs,
            secs = t.elapsed().as_secs_f32(),
            "filled the ways through nodes"
        );
        self.store.set_metadata(ID_KEY, &self.id.to_le_bytes())?;
        self.store.commit(IMPORT_REVISION)?;
        let meta = Meta {
            position: Position {
                id: self.id,
                url: self.start.url,
                sequence: self.start.sequence,
                timestamp: self.start.timestamp,
                revision: IMPORT_REVISION,
            },
            tags: self.tags,
            first: self.start.sequence,
            previous: IMPORT_REVISION - 1,
            next: IMPORT_REVISION + 1,
            journal: None,
        };
        let pairs = MEMBER_RELATIONS.fill(&self.db, self.member_relations.finish(), |txn| {
            meta::write_all(txn, &meta)
        })?;
        info!(
            pairs,
            secs = t.elapsed().as_secs_f32(),
            "filled the relations with each member"
        );
        let [tagged_nodes, ways, relations] = self.counts.map(AtomicU64::into_inner);
        info!(secs = t.elapsed().as_secs_f32(), "finished the state");
        Ok(ImportStats {
            nodes: self.nodes,
            tagged_nodes,
            ways,
            relations,
        })
    }

    /// Imports the PBF file `pbf`, which must be sorted by type and ID, into a new state in `dir`: [`create`](Self::create),
    /// [`load_nodes`](Self::load_nodes), a pass that [`push`](Self::push)es every block, and [`finish`](Self::finish).
    /// `replication`, the stream the file continues in, finds the file's sequence when its header gives none; see
    /// [`replication_start`].
    ///
    /// # Errors
    /// If the file cannot be read or its sequence cannot be found, or the state cannot be written. As for
    /// [`create`](Self::create), a state in use elsewhere is [`FilesError::InUse`](crate::FilesError::InUse).
    pub fn import(
        dir: impl AsRef<Path>,
        pbf: impl AsRef<Path>,
        replication: Option<&Replication>,
        opts: &ImportOpts,
    ) -> Result<ImportStats, StateStoreError> {
        let reader = PbfReader::open(pbf)?;
        let start = replication_start(
            reader.header(),
            opts.replication_url.as_deref(),
            opts.sequence,
            replication,
        )?;
        let mut builder = Self::create(dir, opts.tags, start)?;
        builder.load_nodes(&reader)?;
        let t = Instant::now();
        reader.par_unordered(Select::all(), |block| Ok(builder.push(&block)?))?;
        info!(secs = t.elapsed().as_secs_f32(), "pushed the blocks");
        builder.finish()
    }
}

fn record(id: i64, payload: Vec<u8>) -> Record {
    Record {
        id: id.cast_unsigned(),
        payload,
    }
}

fn remove_file(path: &PathBuf) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}
