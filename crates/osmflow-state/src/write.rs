//! A batch's changes written into the tables: step 3 of an update.

use std::collections::BTreeSet;

use osmflow::{AreaRules, MemberType};
use redb::WriteTransaction;

use crate::blocks::{Blocks, WriteSnapshot};
use crate::pairs::Pair;
use crate::reader::{MEMBER_RELATIONS, NODE_WAYS, NODES, RELATIONS, WAYS};
use crate::records::{
    Record, Records, RelationRecord, WayRecord, member_key, node_payload, relation_is_area,
    relation_payload, way_payload,
};
use crate::update::{Moved, way_pairs};
use crate::{Changes, DamageError, StateStoreError};

/// What a batch's changes did to the objects that did not change themselves.
pub(crate) struct Written {
    /// The ways, by ID, whose nodes moved.
    pub(crate) moved_ways: Vec<i64>,
    /// The relations, by ID, whose members moved or changed.
    pub(crate) moved_relations: Vec<i64>,
}

/// The IDs the state can keep: not below 0.
fn keep<'a>(ids: impl IntoIterator<Item = &'a i64>) -> impl Iterator<Item = u64> {
    ids.into_iter().filter_map(|&id| u64::try_from(id).ok())
}

/// The pairs of the members of a relation; members with negative IDs are left out.
fn member_pairs(id: u64, members: impl IntoIterator<Item = (MemberType, i64)>) -> Vec<Pair> {
    members
        .into_iter()
        .filter_map(|(kind, m)| Some((member_key(kind, u64::try_from(m).ok()?), id)))
        .collect()
}

fn damaged(table: &'static str, record: &Record) -> StateStoreError {
    DamageError::Table {
        table,
        key: record.id,
    }
    .into()
}

fn sorted(mut pairs: Vec<Pair>) -> Vec<Pair> {
    pairs.sort_unstable();
    pairs.dedup();
    pairs
}

/// Writes the way, relation and tagged node records of `changes`, and changes the pair indexes to match. `tags` says
/// whether the records keep tags and metadata.
pub(crate) fn write_batch(
    txn: &WriteTransaction,
    changes: &Changes,
    moved: &[Moved],
    tags: bool,
) -> Result<Written, StateStoreError> {
    let rules = AreaRules::default();
    let old = WriteSnapshot::new(txn);
    let moved_ways: Vec<i64> = NODE_WAYS
        .lookup(&old, moved.iter().map(|m| m.id))?
        .into_iter()
        .map(|(_, way)| way.cast_signed())
        .filter(|w| !changes.ways().contains_key(w))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    // The pairs of the ways and relations before the batch, from their records
    let (mut gone, mut came) = (Vec::new(), Vec::new());
    for r in WAYS.lookup(&old, keep(changes.ways().keys()))? {
        let way = WayRecord::decode(&r).ok_or(damaged("ways", &r))?;
        gone.extend(way_pairs(way.id, &way.nodes));
    }
    let (mut gone_members, mut came_members) = (Vec::new(), Vec::new());
    for r in RELATIONS.lookup(&old, keep(changes.relations().keys()))? {
        let rel = RelationRecord::decode(&r).ok_or(damaged("relations", &r))?;
        gone_members.extend(member_pairs(
            rel.id.cast_unsigned(),
            rel.members.iter().map(|m| (m.kind, m.id)),
        ));
    }
    drop(old);

    let mut ways = Puts::default();
    for (&id, e) in changes.ways() {
        let w = &e.object;
        if !e.deleted {
            came.extend(way_pairs(id, &w.refs));
        }
        ways.put(id, e.deleted, || {
            let details = tags.then(|| (w.tags.iter(), &w.meta));
            way_payload(
                rules.is_area(w.tags.iter()),
                w.refs.iter().copied(),
                details,
            )
        });
    }
    let mut relations = Puts::default();
    for (&id, e) in changes.relations() {
        let r = &e.object;
        let members = || r.members().map(|m| (m.kind, m.id));
        if !e.deleted {
            came_members.extend(member_pairs(id.cast_unsigned(), members()));
        }
        relations.put(id, e.deleted, || {
            let details = tags.then(|| (r.tags.iter(), &r.meta));
            relation_payload(relation_is_area(r.tags.iter()), r.members(), details)
        });
    }
    let mut nodes = Puts::default();
    if tags {
        for (&id, e) in changes.nodes() {
            let n = &e.object;
            nodes.put(id, e.deleted || n.tags.is_empty(), || {
                node_payload(n.tags.iter(), &n.meta)
            });
        }
    }
    ways.write(txn, &WAYS)?;
    relations.write(txn, &RELATIONS)?;
    nodes.write(txn, &NODES)?;
    NODE_WAYS.apply(txn, &sorted(gone), &sorted(came))?;
    MEMBER_RELATIONS.apply(txn, &sorted(gone_members), &sorted(came_members))?;

    // The relations that have a moved node, or a way that changed or moved, and did not change themselves
    let members = moved
        .iter()
        .map(|m| member_key(MemberType::Node, m.id))
        .chain(
            keep(changes.ways().keys().chain(&moved_ways)).map(|w| member_key(MemberType::Way, w)),
        );
    let moved_relations = MEMBER_RELATIONS
        .lookup(&WriteSnapshot::new(txn), members)?
        .into_iter()
        .map(|(_, rel)| rel.cast_signed())
        .filter(|r| !changes.relations().contains_key(r))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    Ok(Written {
        moved_ways,
        moved_relations,
    })
}

/// The records to write and the IDs to remove from one table, in ID order as `changes` gives them.
#[derive(Default)]
struct Puts {
    puts: Vec<Record>,
    deletes: Vec<u64>,
}

impl Puts {
    /// Removes object `id` if `delete`, else writes the payload `payload` makes; objects with negative IDs are skipped.
    fn put(&mut self, id: i64, delete: bool, payload: impl FnOnce() -> Vec<u8>) {
        let Ok(id) = u64::try_from(id) else {
            return;
        };
        if delete {
            self.deletes.push(id);
        } else {
            self.puts.push(Record {
                id,
                payload: payload(),
            });
        }
    }

    fn write(
        &self,
        txn: &WriteTransaction,
        table: &Blocks<Records>,
    ) -> Result<(), StateStoreError> {
        table.put(txn, &self.puts, &self.deletes)
    }
}
