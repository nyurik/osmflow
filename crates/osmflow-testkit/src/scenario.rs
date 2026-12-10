//! The objects of two states and the diffs between them: an import of `old()` with the diffs of `diffs()` applied is an
//! import of `new()`. And a state whose node file is damaged.

#![allow(
    clippy::must_use_candidate,
    clippy::missing_panics_doc,
    reason = "fixtures that tests build from by name"
)]

use std::fs;
use std::path::Path;

use osmflow::MemberType::{Node, Relation, Way};

use crate::{Do, Obj, node, rel, way};

/// The objects of the older state.
pub fn old() -> Vec<Obj> {
    vec![
        node(1, 10, 10),
        node(2, 20, 20).tag("amenity", "cafe"),
        node(3, 30, 30),
        node(4, 40, 40),
        node(5, 50, 50),
        node(6, 60, 60),
        way(10, &[1, 2, 3]).tag("highway", "residential"),
        way(11, &[3, 4, 5, 3]).tag("building", "yes"),
        way(12, &[5, 6]).tag("highway", "path"),
        rel(20, &[(Way, 10, "outer"), (Node, 6, "")]).tag("type", "multipolygon"),
        rel(21, &[(Way, 11, ""), (Node, 2, "stop")]).tag("type", "route"),
        rel(22, &[(Relation, 20, "")]).tag("type", "boundary"),
    ]
}

/// Three diffs, 101 to 103, that change `old()` into `new()`.
/// Three diffs, as `stream` takes them, one batch each when merged one by one.
pub fn diffs() -> [Vec<(Do, Obj)>; 3] {
    [
        vec![
            (
                Do::Modify,
                node(2, 21, 21)
                    .tag("amenity", "cafe")
                    .tag("name", "X")
                    .ver(2),
            ),
            (Do::Create, node(7, 70, 70)),
            (Do::Create, way(13, &[6, 7]).tag("highway", "service")),
            (
                Do::Modify,
                way(12, &[5, 6, 7]).tag("highway", "path").ver(2),
            ),
        ],
        vec![
            (Do::Delete, node(6, 60, 60).ver(2)),
            (Do::Delete, way(13, &[]).ver(2)),
            (
                Do::Modify,
                rel(21, &[(Way, 11, ""), (Way, 12, "x")])
                    .tag("type", "route")
                    .tag("name", "r")
                    .ver(2),
            ),
        ],
        vec![
            (
                Do::Modify,
                way(10, &[1, 3]).tag("highway", "residential").ver(2),
            ),
            (Do::Modify, node(7, 71, 71).ver(2)),
        ],
    ]
}

/// The older state with the diffs applied.
pub fn new() -> Vec<Obj> {
    vec![
        node(1, 10, 10),
        node(2, 21, 21)
            .tag("amenity", "cafe")
            .tag("name", "X")
            .ver(2),
        node(3, 30, 30),
        node(4, 40, 40),
        node(5, 50, 50),
        node(7, 71, 71).ver(2),
        way(10, &[1, 3]).tag("highway", "residential").ver(2),
        way(11, &[3, 4, 5, 3]).tag("building", "yes"),
        way(12, &[5, 6, 7]).tag("highway", "path").ver(2),
        rel(20, &[(Way, 10, "outer"), (Node, 6, "")]).tag("type", "multipolygon"),
        rel(21, &[(Way, 11, ""), (Way, 12, "x")])
            .tag("type", "route")
            .tag("name", "r")
            .ver(2),
        rel(22, &[(Relation, 20, "")]).tag("type", "boundary"),
    ]
}

/// The objects of a state of three nodes and a way, and the diff that adds a node to the way, a change that moves no
/// node: only a sink reads the nodes.
pub fn short_way() -> (Vec<Obj>, Vec<(Do, Obj)>) {
    let objects = vec![
        node(1, 10, 10),
        node(2, 20, 20),
        node(3, 30, 30),
        way(10, &[1, 2]).tag("highway", "path"),
    ];
    let diff = vec![(
        Do::Modify,
        way(10, &[1, 2, 3]).tag("highway", "path").ver(2),
    )];
    (objects, diff)
}

/// Damages the node file of a state of [`short_way`]'s objects: its only block, past the page's header and block
/// table, gets a mask and numbers that cannot be decoded, so a read of node 1, 2 or 3 meets a damaged page.
pub fn damage_nodes(cache: &Path) {
    let mut bytes = fs::read(cache).unwrap();
    let at = 4096 + 24 + 6 + 3;
    bytes[at..at + 22].fill(0xff);
    fs::write(cache, bytes).unwrap();
}
