//! The records of ways, relations and tagged nodes, and how a block of them is written.
//!
//! A record is its object's ID and a payload; a block lists its records as the step from the ID before, the payload's
//! length and the payload. A payload starts with a flags byte, then holds what the object has, as varints, zigzagged
//! when signed, and strings as a length and the bytes:
//!
//! * a way: its node IDs, as [`pack_ids`] writes them, with their length first;
//! * a relation: its members' number, then each as its type, the step of its ID from the member before, and its role;
//! * a tagged node: nothing but what follows;
//! * with tags kept, last: the tags' number and each tag as key and value, then which of the metadata the object has
//!   and the values: version, timestamp in milliseconds, changeset, user ID and user name.

use std::sync::Arc;

use osmflow::osc::Meta;
use osmflow::{Info, MemberType, Timestamp, varint};

use crate::blocks::{BLOCK, Codec};
use crate::cursor::Cursor;
use crate::ids::{pack_ids, unpack_ids};

/// Flags of a way's or relation's payload: it is an area; and its tags and metadata follow.
const AREA: u8 = 1;
const DETAILS: u8 = 2;

/// An object's ID and its encoded payload.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Record {
    pub(crate) id: u64,
    pub(crate) payload: Vec<u8>,
}

/// Records, coded.
pub(crate) struct Records;

impl Codec for Records {
    type Item = Record;

    fn id(record: &Record) -> u64 {
        record.id
    }

    fn decode_where(block: u64, bytes: &[u8], wanted: impl Fn(u64) -> bool) -> Option<Vec<Record>> {
        let mut b = Cursor::new(bytes);
        let mut out = Vec::new();
        let mut id = block.checked_mul(BLOCK)?;
        while !b.is_empty() {
            id = id.checked_add(b.varint()?)?;
            let payload = b.bytes()?;
            if wanted(id) {
                out.push(Record {
                    id,
                    payload: payload.to_vec(),
                });
            }
        }
        Some(out)
    }

    fn encode(records: &[Record]) -> Vec<u8> {
        let mut out = Vec::new();
        let mut id = records[0].id / BLOCK * BLOCK;
        for r in records {
            varint::write(&mut out, r.id - id);
            id = r.id;
            varint::write(&mut out, r.payload.len() as u64);
            out.extend_from_slice(&r.payload);
        }
        out
    }
}

/// An object's tags and metadata.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Details {
    /// The tags, in the order the object has them.
    pub tags: Vec<(String, String)>,
    /// The version, time, changeset and user of its last edit, each none where the data leaves it out.
    pub meta: Meta,
}

/// A way, as the state keeps it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WayRecord {
    /// The way's ID.
    pub id: i64,
    /// The IDs of its nodes, in order; closed when the last is the first.
    pub nodes: Vec<i64>,
    /// Whether its tags make it an area, if it is closed, by the state's [`AreaRules`](osmflow::AreaRules).
    pub area: bool,
    /// Its tags and metadata, if the state keeps them.
    pub details: Option<Details>,
}

/// A relation's member.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberRecord {
    /// What the member is.
    pub kind: MemberType,
    /// The member's ID.
    pub id: i64,
    /// The member's part in the relation, often empty.
    pub role: String,
}

/// A relation, as the state keeps it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationRecord {
    /// The relation's ID.
    pub id: i64,
    /// Its members, in order.
    pub members: Vec<MemberRecord>,
    /// Whether it is an area: `type=multipolygon` or `type=boundary`.
    pub area: bool,
    /// Its tags and metadata, if the state keeps them.
    pub details: Option<Details>,
}

/// A node with tags, which is also in the node file with its location.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeRecord {
    /// The node's ID.
    pub id: i64,
    /// Its tags and metadata.
    pub details: Details,
}

/// Whether a relation with these tags is an area.
pub(crate) fn relation_is_area<'a>(tags: impl IntoIterator<Item = (&'a str, &'a str)>) -> bool {
    tags.into_iter()
        .any(|(k, v)| k == "type" && matches!(v, "multipolygon" | "boundary"))
}

/// A PBF file's metadata, leaving out what it marks as missing.
pub(crate) fn meta_of(info: Option<Info<'_>>) -> Meta {
    info.map_or_else(Meta::default, |i| Meta {
        version: (i.version >= 0).then_some(i.version),
        timestamp: (i.timestamp != Timestamp::EPOCH).then_some(i.timestamp),
        changeset: (i.changeset != 0).then_some(i.changeset),
        uid: (i.uid != 0).then_some(i.uid),
        user: (!i.user.is_empty()).then(|| Arc::from(i.user)),
    })
}

/// What the state keeps of tags and metadata, as they are given to the encoders.
pub(crate) type Given<'a, T> = Option<(T, &'a Meta)>;

fn put_str(out: &mut Vec<u8>, s: &str) {
    varint::write(out, s.len() as u64);
    out.extend_from_slice(s.as_bytes());
}

fn put_details<'a>(
    out: &mut Vec<u8>,
    tags: impl ExactSizeIterator<Item = (&'a str, &'a str)>,
    m: &Meta,
) {
    varint::write(out, tags.len() as u64);
    for (k, v) in tags {
        put_str(out, k);
        put_str(out, v);
    }
    let present = [
        m.version.is_some(),
        m.timestamp.is_some(),
        m.changeset.is_some(),
        m.uid.is_some(),
        m.user.is_some(),
    ];
    out.push(
        present
            .iter()
            .enumerate()
            .fold(0, |b, (i, &p)| b | (u8::from(p) << i)),
    );
    let signed = |out: &mut Vec<u8>, v: Option<i64>| {
        if let Some(v) = v {
            varint::write(out, varint::zigzag(v));
        }
    };
    signed(out, m.version.map(i64::from));
    signed(out, m.timestamp.map(Timestamp::as_millis));
    signed(out, m.changeset);
    signed(out, m.uid.map(i64::from));
    if let Some(u) = &m.user {
        put_str(out, u);
    }
}

/// The payload of a way.
pub(crate) fn way_payload<'a>(
    area: bool,
    nodes: impl Iterator<Item = i64>,
    details: Given<'a, impl ExactSizeIterator<Item = (&'a str, &'a str)>>,
) -> Vec<u8> {
    let mut packed = Vec::new();
    pack_ids(&mut packed, nodes);
    let mut out = vec![flags(area, details.is_some())];
    varint::write(&mut out, packed.len() as u64);
    out.extend_from_slice(&packed);
    if let Some((tags, meta)) = details {
        put_details(&mut out, tags, meta);
    }
    out
}

/// The payload of a relation.
pub(crate) fn relation_payload<'a, 'm>(
    area: bool,
    members: impl ExactSizeIterator<Item = osmflow::Member<'m>>,
    details: Given<'a, impl ExactSizeIterator<Item = (&'a str, &'a str)>>,
) -> Vec<u8> {
    let mut out = vec![flags(area, details.is_some())];
    varint::write(&mut out, members.len() as u64);
    let mut prev = 0_i64;
    for m in members {
        out.push(kind_number(m.kind));
        varint::write(&mut out, varint::zigzag(m.id.wrapping_sub(prev)));
        prev = m.id;
        put_str(&mut out, m.role);
    }
    if let Some((tags, meta)) = details {
        put_details(&mut out, tags, meta);
    }
    out
}

/// The payload of a tagged node.
pub(crate) fn node_payload<'a>(
    tags: impl ExactSizeIterator<Item = (&'a str, &'a str)>,
    meta: &Meta,
) -> Vec<u8> {
    let mut out = Vec::new();
    put_details(&mut out, tags, meta);
    out
}

fn flags(area: bool, details: bool) -> u8 {
    (if area { AREA } else { 0 }) | (if details { DETAILS } else { 0 })
}

/// The number a member type is kept as, which is also the low bits of its key in the member index.
pub(crate) fn kind_number(kind: MemberType) -> u8 {
    match kind {
        MemberType::Node => 0,
        MemberType::Way => 1,
        MemberType::Relation => 2,
    }
}

/// The type in the low bits of a member index key.
pub(crate) fn kind_of_key(key: u64) -> Option<MemberType> {
    kind_of(u8::try_from(key & 3).ok()?)
}

/// The type a number stands for; none for a number no type has.
fn kind_of(number: u8) -> Option<MemberType> {
    match number {
        0 => Some(MemberType::Node),
        1 => Some(MemberType::Way),
        2 => Some(MemberType::Relation),
        _ => None,
    }
}

/// The key of a member in the member index: its ID, and its type in the two low bits.
pub(crate) fn member_key(kind: MemberType, id: u64) -> u64 {
    debug_assert!(id < 1 << 62, "member ID {id} does not fit a key");
    id << 2 | u64::from(kind_number(kind))
}

/// The details of an object, read from the cursor.
fn details(c: &mut Cursor<'_>) -> Option<Details> {
    let tags = RecordTags::read(c, true)?
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect();
    Some(Details {
        tags,
        meta: meta(c)?,
    })
}

/// The metadata of an object, read from the cursor.
fn meta(c: &mut Cursor<'_>) -> Option<Meta> {
    let present = c.byte()?;
    let has = |i: u8| present & (1 << i) != 0;
    let mut meta = Meta::default();
    if has(0) {
        meta.version = Some(i32::try_from(c.signed()?).ok()?);
    }
    if has(1) {
        meta.timestamp = Some(Timestamp::from_millis(c.signed()?));
    }
    if has(2) {
        meta.changeset = Some(c.signed()?);
    }
    if has(3) {
        meta.uid = Some(i32::try_from(c.signed()?).ok()?);
    }
    if has(4) {
        meta.user = Some(Arc::from(c.string()?));
    }
    Some(meta)
}

/// The tags of a record, borrowed from its payload and read as the iterator goes, without allocating. What the
/// predicate of [`Reader::ways_in_where`](crate::Reader::ways_in_where) and its relatives is given.
///
/// The tags come in the order the object has them. A state that keeps no tags (see
/// [`Reader::tags`](crate::Reader::tags)) has none to give: the iterator is empty and [`get`](Self::get) finds nothing.
/// The predicate only sees the tags of records that are well-formed throughout: a damaged record is an error whatever
/// the predicate would say, and never reaches it.
///
/// ```
/// use osmflow_state::RecordTags;
///
/// fn is_open_road(tags: RecordTags<'_>) -> bool {
///     tags.get("highway").is_some() && tags.get("access") != Some("no")
/// }
/// ```
#[derive(Clone)]
pub struct RecordTags<'a> {
    c: Cursor<'a>,
    left: usize,
}

impl<'a> RecordTags<'a> {
    /// The tags at `c`, if `present`: their number, then each as key and value. `c` is left after them. None if they
    /// are damaged, so the tags given out can all be read.
    fn read(c: &mut Cursor<'a>, present: bool) -> Option<Self> {
        let left = if present { c.count()? } else { 0 };
        let tags = Self { c: c.clone(), left };
        for _ in 0..left {
            c.str()?;
            c.str()?;
        }
        Some(tags)
    }

    /// The value of the first tag with `key`, if the object has one.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&'a str> {
        self.clone().find(|&(k, _)| k == key).map(|(_, v)| v)
    }
}

impl<'a> Iterator for RecordTags<'a> {
    type Item = (&'a str, &'a str);

    fn next(&mut self) -> Option<Self::Item> {
        self.left = self.left.checked_sub(1)?;
        Some((self.c.str()?, self.c.str()?))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.left, Some(self.left))
    }
}

/// The details a record's flags say it has, if it does; an error if they are damaged.
fn optional_details(flags: u8, c: &mut Cursor<'_>) -> Result<Option<Details>, Damaged> {
    if flags & DETAILS == 0 {
        return Ok(None);
    }
    details(c).map(Some).ok_or(Damaged)
}

/// A payload that cannot be read.
pub(crate) struct Damaged;

/// A way's payload, checked throughout and not yet unpacked.
struct WayParts<'a> {
    flags: u8,
    nodes: &'a [u8],
    tags: RecordTags<'a>,
    meta: Option<Meta>,
}

impl<'a> WayParts<'a> {
    /// Checks the whole payload without allocating, but for a user name; none if it is damaged.
    fn read(payload: &'a [u8]) -> Option<Self> {
        let mut c = Cursor::new(payload);
        let flags = c.byte()?;
        let nodes = c.bytes()?;
        let mut steps = Cursor::new(nodes);
        while !steps.is_empty() {
            steps.varint()?;
        }
        let present = flags & DETAILS != 0;
        let tags = RecordTags::read(&mut c, present)?;
        let meta = if present { Some(meta(&mut c)?) } else { None };
        c.is_empty().then_some(Self {
            flags,
            nodes,
            tags,
            meta,
        })
    }

    fn into_way(self, id: u64) -> Option<WayRecord> {
        Some(WayRecord {
            id: id.cast_signed(),
            nodes: unpack_ids(self.nodes)?,
            area: self.flags & AREA != 0,
            details: self.meta.map(|meta| Details {
                tags: self
                    .tags
                    .map(|(k, v)| (k.to_owned(), v.to_owned()))
                    .collect(),
                meta,
            }),
        })
    }
}

impl WayRecord {
    /// The way of a record; none if its payload is damaged.
    pub(crate) fn decode(r: &Record) -> Option<Self> {
        WayParts::read(&r.payload)?.into_way(r.id)
    }

    /// The way of a record if `keep` accepts its tags; none if not. The payload is checked first, so `keep` sees
    /// the tags of well-formed records only and a damaged one is an error whatever it would say; the nodes and tag
    /// strings of a way it turns down are never unpacked.
    pub(crate) fn decode_where(
        r: &Record,
        keep: impl FnOnce(RecordTags<'_>) -> bool,
    ) -> Result<Option<Self>, Damaged> {
        let parts = WayParts::read(&r.payload).ok_or(Damaged)?;
        if !keep(parts.tags.clone()) {
            return Ok(None);
        }
        parts.into_way(r.id).map(Some).ok_or(Damaged)
    }
}

impl RelationRecord {
    /// The relation of a record; none if its payload is damaged.
    pub(crate) fn decode(r: &Record) -> Option<Self> {
        let mut c = Cursor::new(&r.payload);
        let flags = c.byte()?;
        let mut prev = 0_i64;
        let members = (0..c.count()?)
            .map(|_| {
                let kind = kind_of(c.byte()?)?;
                prev = prev.wrapping_add(c.signed()?);
                Some(MemberRecord {
                    kind,
                    id: prev,
                    role: c.string()?,
                })
            })
            .collect::<Option<_>>()?;
        let details = optional_details(flags, &mut c).ok()?;
        c.is_empty().then_some(Self {
            id: r.id.cast_signed(),
            members,
            area: flags & AREA != 0,
            details,
        })
    }
}

impl NodeRecord {
    /// The node of a record; none if its payload is damaged.
    pub(crate) fn decode(r: &Record) -> Option<Self> {
        let mut c = Cursor::new(&r.payload);
        let details = details(&mut c)?;
        c.is_empty().then_some(Self {
            id: r.id.cast_signed(),
            details,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::iter::Empty;

    use osmflow::Member;

    use super::*;

    #[test]
    fn records_with_trailing_bytes_are_damaged() {
        let mut payload = way_payload(
            false,
            [5, 3].into_iter(),
            None::<(Empty<(&str, &str)>, &Meta)>,
        );
        let id = 7;
        assert!(
            WayRecord::decode(&Record {
                id,
                payload: payload.clone()
            })
            .is_some()
        );
        payload.push(0);
        assert_eq!(WayRecord::decode(&Record { id, payload }), None);
    }

    #[test]
    fn records_round_trip() {
        let meta = Meta {
            version: Some(3),
            timestamp: Some(Timestamp::from_secs(1_600_000_000)),
            changeset: Some(-5),
            uid: Some(42),
            user: Some(Arc::from("ünï")),
        };
        let tags = [("highway", "path"), ("name", "")];
        let way = way_payload(
            true,
            [5, 3, 9].into_iter(),
            Some((tags.iter().copied(), &meta)),
        );
        let r = Record {
            id: 7,
            payload: way,
        };
        let w = WayRecord::decode(&r).unwrap();
        assert_eq!(
            (w.id, w.nodes.as_slice(), w.area),
            (7, &[5, 3, 9][..], true)
        );
        let d = w.details.unwrap();
        assert_eq!(
            (d.tags.len(), d.tags[1].0.as_str(), d.meta),
            (2, "name", meta)
        );

        let members = [
            Member {
                kind: MemberType::Way,
                id: 10,
                role: "outer",
            },
            Member {
                kind: MemberType::Node,
                id: 4,
                role: "",
            },
        ];
        let none: Given<'_, Empty<(&str, &str)>> = None;
        let payload = relation_payload(false, members.iter().copied(), none);
        let rel = RelationRecord::decode(&Record { id: 8, payload }).unwrap();
        assert_eq!(rel.members.len(), 2);
        assert_eq!(
            (rel.members[1].kind, rel.members[1].id),
            (MemberType::Node, 4)
        );
        assert_eq!(
            (rel.members[0].role.as_str(), rel.area, rel.details),
            ("outer", false, None)
        );

        let records = [
            r.clone(),
            Record {
                id: 300,
                payload: vec![1, 2],
            },
        ];
        assert_eq!(
            Records::decode(0, &Records::encode(&records[..1])).as_deref(),
            Some(&records[..1])
        );
        assert_eq!(
            Records::decode(1, &Records::encode(&records[1..])).as_deref(),
            Some(&records[1..])
        );
    }

    #[test]
    fn unwanted_records_are_left_out_but_still_checked() {
        let records = [3, 7, 9].map(|id| Record {
            id,
            payload: vec![1, 2],
        });
        let bytes = Records::encode(&records);
        let seven = |bytes| Records::decode_where(0, bytes, |id| id == 7);
        assert_eq!(seven(&bytes).as_deref(), Some(&records[1..2]));
        assert_eq!(seven(&bytes[..bytes.len() - 1]), None, "9 is cut off");
    }

    #[test]
    fn damaged_records_are_none() {
        let long = Records::encode(&[Record {
            id: 7,
            payload: vec![1, 2, 3],
        }]);
        assert!(Records::decode(0, &long).is_some());
        assert_eq!(Records::decode(0, &long[..long.len() - 1]), None, "cut off");
        assert_eq!(Records::decode(0, &[0x80]), None);
        let way = Record {
            id: 1,
            payload: vec![DETAILS, 0],
        };
        assert!(WayRecord::decode(&way).is_none(), "no details");
        let rel = Record {
            id: 1,
            payload: vec![0, 1, 3, 0, 0],
        };
        assert!(RelationRecord::decode(&rel).is_none(), "no type 3");
    }

    /// What `decode` and `decode_where` make of a payload, for both answers of `keep`.
    fn assert_agree(payload: &[u8], case: &str) {
        let r = Record {
            id: 7,
            payload: payload.to_vec(),
        };
        let decoded = WayRecord::decode(&r);
        for keep in [true, false] {
            let filtered = WayRecord::decode_where(&r, |_| keep);
            assert_eq!(filtered.is_ok(), decoded.is_some(), "{case}, keep {keep}");
            if keep {
                assert_eq!(filtered.ok().flatten(), decoded, "{case}");
            }
        }
    }

    fn way_payloads() -> Vec<Vec<u8>> {
        let meta = Meta {
            version: Some(3),
            timestamp: Some(Timestamp::from_secs(1_600_000_000)),
            changeset: Some(-5),
            uid: Some(42),
            user: Some(Arc::from("ünï")),
        };
        let tags = [("highway", "path"), ("name", "")];
        let none = None::<(Empty<(&str, &str)>, &Meta)>;
        vec![
            way_payload(false, [5, 3, 9].into_iter(), none.clone()),
            way_payload(
                true,
                [5, 3, 9].into_iter(),
                Some((tags.iter().copied(), &Meta::default())),
            ),
            way_payload(
                false,
                [1, 1_000_000, -4].into_iter(),
                Some((tags.iter().copied(), &meta)),
            ),
        ]
    }

    #[test]
    fn filtered_and_plain_decoding_agree_on_every_prefix_and_byte_change() {
        for good in way_payloads() {
            assert!(
                WayRecord::decode(&Record {
                    id: 7,
                    payload: good.clone()
                })
                .is_some()
            );
            assert_agree(&good, "good");
            for end in 0..good.len() {
                assert_agree(&good[..end], &format!("prefix {end}"));
            }
            for at in 0..good.len() {
                for value in 0..=u8::MAX {
                    let mut bad = good.clone();
                    bad[at] = value;
                    assert_agree(&bad, &format!("byte {at} = {value}"));
                }
            }
        }
    }

    #[test]
    fn a_predicate_is_only_given_the_tags_of_a_record_that_is_whole() {
        let big = |v: i64| {
            let mut out = Vec::new();
            varint::write(&mut out, varint::zigzag(v));
            out
        };
        let with_meta =
            |present: u8, value: Vec<u8>| [vec![DETAILS, 0, 0, present], value].concat();
        for (case, payload) in [
            ("tag count beyond the bytes", vec![DETAILS, 0, 9, 1, b'a']),
            (
                "a tag that is not UTF-8",
                vec![DETAILS, 0, 1, 1, 0xff, 0, 0],
            ),
            ("version beyond i32", with_meta(1, big(1 << 33))),
            ("uid beyond i32", with_meta(8, big(1 << 33))),
        ] {
            let r = Record { id: 7, payload };
            assert!(
                WayRecord::decode_where(&r, |_| panic!("{case}: the predicate ran")).is_err(),
                "{case}"
            );
            assert_eq!(WayRecord::decode(&r), None, "{case}");
        }
    }
}
