//! Test fixtures: objects described once, written as a PBF file and as osmChange diffs of a local replication stream.

#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    reason = "a protobuf encoder reinterprets integers on purpose"
)]

use std::fmt::Write as _;
use std::fs;
use std::path::Path;

use osmflow::osc::{Replication, sequence_path};
use osmflow::{MemberType, Timestamp};

type Tags = Vec<(&'static str, &'static str)>;

/// A node, way or relation, with its version: its other metadata follows from the version.
#[derive(Debug, Clone)]
pub(crate) enum Obj {
    Node {
        id: i64,
        loc: (i32, i32),
        tags: Tags,
        v: i32,
    },
    Way {
        id: i64,
        refs: Vec<i64>,
        tags: Tags,
        v: i32,
    },
    Rel {
        id: i64,
        members: Vec<(MemberType, i64, &'static str)>,
        tags: Tags,
        v: i32,
    },
}

pub(crate) fn node(id: i64, lat: i32, lon: i32) -> Obj {
    Obj::Node {
        id,
        loc: (lat * 1_000_000, lon * 1_000_000),
        tags: vec![],
        v: 1,
    }
}

pub(crate) fn way(id: i64, refs: &[i64]) -> Obj {
    Obj::Way {
        id,
        refs: refs.to_vec(),
        tags: vec![],
        v: 1,
    }
}

pub(crate) fn rel(id: i64, members: &[(MemberType, i64, &'static str)]) -> Obj {
    Obj::Rel {
        id,
        members: members.to_vec(),
        tags: vec![],
        v: 1,
    }
}

impl Obj {
    pub(crate) fn tag(mut self, k: &'static str, v: &'static str) -> Self {
        match &mut self {
            Self::Node { tags, .. } | Self::Way { tags, .. } | Self::Rel { tags, .. } => {
                tags.push((k, v));
            }
        }
        self
    }

    pub(crate) fn ver(mut self, version: i32) -> Self {
        match &mut self {
            Self::Node { v, .. } | Self::Way { v, .. } | Self::Rel { v, .. } => *v = version,
        }
        self
    }

    fn version(&self) -> i32 {
        match self {
            Self::Node { v, .. } | Self::Way { v, .. } | Self::Rel { v, .. } => *v,
        }
    }

    fn id(&self) -> i64 {
        match self {
            Self::Node { id, .. } | Self::Way { id, .. } | Self::Rel { id, .. } => *id,
        }
    }

    fn tags(&self) -> &Tags {
        match self {
            Self::Node { tags, .. } | Self::Way { tags, .. } | Self::Rel { tags, .. } => tags,
        }
    }

    fn element(&self) -> &'static str {
        match self {
            Self::Node { .. } => "node",
            Self::Way { .. } => "way",
            Self::Rel { .. } => "relation",
        }
    }
}

/// The seconds of an object's last edit.
fn seconds(version: i32) -> i64 {
    1_700_000_000 + i64::from(version)
}

fn varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn zig(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

/// A message, as the bytes of its fields.
#[derive(Default)]
struct Msg(Vec<u8>);

impl Msg {
    fn num(&mut self, field: u32, v: u64) -> &mut Self {
        varint(&mut self.0, u64::from(field) << 3);
        varint(&mut self.0, v);
        self
    }

    fn bytes(&mut self, field: u32, b: &[u8]) -> &mut Self {
        varint(&mut self.0, u64::from(field) << 3 | 2);
        varint(&mut self.0, b.len() as u64);
        self.0.extend_from_slice(b);
        self
    }

    fn packed(&mut self, field: u32, values: impl IntoIterator<Item = u64>) -> &mut Self {
        let mut b = Vec::new();
        values.into_iter().for_each(|v| varint(&mut b, v));
        self.bytes(field, &b)
    }

    fn deltas(&mut self, field: u32, values: &[i64]) -> &mut Self {
        let mut prev = 0;
        let steps = values.iter().map(|&v| {
            let step = zig(v - prev);
            prev = v;
            step
        });
        self.packed(field, steps.collect::<Vec<_>>())
    }
}

/// The strings of a block, in the order they were first used; index 0 is the empty string.
struct Strings(Vec<&'static str>);

impl Strings {
    fn id(&mut self, s: &'static str) -> u64 {
        let at = self.0.iter().position(|&x| x == s).unwrap_or_else(|| {
            self.0.push(s);
            self.0.len() - 1
        });
        at as u64
    }
}

fn info(version: i32, strings: &mut Strings) -> Msg {
    let mut m = Msg::default();
    m.num(1, version as u64)
        .num(2, seconds(version) as u64)
        .num(3, 100 + version as u64)
        .num(4, 7)
        .num(5, strings.id("bob"));
    m
}

/// One object of a block's group.
fn pbf_object(o: &Obj, strings: &mut Strings) -> Msg {
    let mut m = Msg::default();
    let (keys, vals): (Vec<u64>, Vec<u64>) = o
        .tags()
        .iter()
        .map(|&(k, v)| (strings.id(k), strings.id(v)))
        .unzip();
    match o {
        Obj::Node { id, .. } => {
            m.num(1, zig(*id));
        }
        Obj::Way { id, .. } | Obj::Rel { id, .. } => {
            m.num(1, *id as u64);
        }
    }
    m.packed(2, keys).packed(3, vals);
    m.bytes(4, &info(o.version(), strings).0);
    match o {
        Obj::Node { loc, .. } => {
            m.num(8, zig(i64::from(loc.0)))
                .num(9, zig(i64::from(loc.1)));
        }
        Obj::Way { refs, .. } => {
            m.deltas(8, refs);
        }
        Obj::Rel { members, .. } => {
            m.packed(8, members.iter().map(|&(_, _, role)| strings.id(role)));
            m.deltas(9, &members.iter().map(|m| m.1).collect::<Vec<_>>());
            m.packed(
                10,
                members.iter().map(|m| match m.0 {
                    MemberType::Node => 0,
                    MemberType::Way => 1,
                    MemberType::Relation => 2,
                }),
            );
        }
    }
    m
}

/// A blob of an uncompressed block, framed with its header.
fn frame(out: &mut Vec<u8>, kind: &str, block: &Msg) {
    let mut blob = Msg::default();
    blob.bytes(1, &block.0).num(2, block.0.len() as u64);
    let mut header = Msg::default();
    header.bytes(1, kind.as_bytes()).num(3, blob.0.len() as u64);
    out.extend_from_slice(&(header.0.len() as u32).to_be_bytes());
    out.extend_from_slice(&header.0);
    out.extend_from_slice(&blob.0);
}

/// A PBF file of `objects`, sorted by type and ID, whose header gives the replication `sequence`, if any. The nodes,
/// the ways and the relations are a block each.
pub(crate) fn pbf(objects: &[Obj], sequence: Option<i64>) -> Vec<u8> {
    let mut out = Vec::new();
    let mut header = Msg::default();
    header
        .bytes(4, b"OsmSchema-V0.6")
        .bytes(5, b"Sort.Type_then_ID");
    if let Some(sequence) = sequence {
        header.num(32, seconds(0) as u64).num(33, sequence as u64);
    }
    frame(&mut out, "OSMHeader", &header);
    let mut sorted = objects.to_vec();
    sorted.sort_by_key(|o| (o.element() == "relation", o.element() == "way", o.id()));
    for (field, element) in [(1, "node"), (3, "way"), (4, "relation")] {
        let mut strings = Strings(vec![""]);
        let mut group = Msg::default();
        for o in sorted.iter().filter(|o| o.element() == element) {
            group.bytes(field, &pbf_object(o, &mut strings).0);
        }
        if group.0.is_empty() {
            continue;
        }
        let mut table = Msg::default();
        strings.0.iter().for_each(|s| {
            table.bytes(1, s.as_bytes());
        });
        let mut block = Msg::default();
        block.bytes(1, &table.0).bytes(2, &group.0);
        frame(&mut out, "OSMData", &block);
    }
    out
}

/// What a diff does to an object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Do {
    Create,
    Modify,
    Delete,
}

fn deg(v: i32) -> String {
    format!("{}.{:07}", v / 10_000_000, v % 10_000_000)
}

fn xml(action: Do, o: &Obj) -> String {
    let name = ["create", "modify", "delete"][action as usize];
    let el = o.element();
    let mut s = format!(
        "<{name}><{el} id=\"{}\" version=\"{}\"",
        o.id(),
        o.version()
    );
    if action != Do::Delete {
        let v = o.version();
        write!(
            s,
            " timestamp=\"{}\" changeset=\"{}\" uid=\"7\" user=\"bob\"",
            Timestamp::from_secs(seconds(v)),
            100 + v
        )
        .unwrap();
        if let Obj::Node { loc, .. } = o {
            write!(s, " lat=\"{}\" lon=\"{}\"", deg(loc.0), deg(loc.1)).unwrap();
        }
    }
    s.push('>');
    if action != Do::Delete {
        for (k, v) in o.tags() {
            write!(s, "<tag k=\"{k}\" v=\"{v}\"/>").unwrap();
        }
        match o {
            Obj::Node { .. } => {}
            Obj::Way { refs, .. } => refs
                .iter()
                .for_each(|r| write!(s, "<nd ref=\"{r}\"/>").unwrap()),
            Obj::Rel { members, .. } => members.iter().for_each(|(kind, id, role)| {
                let kind: &str = (*kind).into();
                write!(s, "<member type=\"{kind}\" ref=\"{id}\" role=\"{role}\"/>").unwrap();
            }),
        }
    }
    write!(s, "</{el}></{name}>").unwrap();
    s
}

/// The sequences the diffs of a stream are written at: the first diff, and then each next.
pub(crate) type Diff<'a> = &'a [(Do, Obj)];

/// Writes a local replication stream into `dir` whose diffs are `diffs`, the first of them diff `first`, each state a
/// minute after the one before, and returns it.
pub(crate) fn stream(dir: &Path, first: u64, diffs: &[Diff<'_>]) -> Replication {
    for (sequence, diff) in (first..).zip(diffs) {
        let path = dir.join(sequence_path(sequence));
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let changes: String = diff.iter().map(|(a, o)| xml(*a, o)).collect();
        let osc = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<osmChange version=\"0.6\">\n{changes}\n</osmChange>\n"
        );
        fs::write(path.with_extension("osc.gz"), osc).unwrap();
        let state = format!(
            "sequenceNumber={sequence}\ntimestamp=2026-11-01T00\\:{:02}\\:00Z\n",
            sequence % 60
        );
        fs::write(path.with_extension("state.txt"), &state).unwrap();
        fs::write(dir.join("state.txt"), state).unwrap();
    }
    Replication::local(dir)
}
