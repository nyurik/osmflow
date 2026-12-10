-- The `osm` schema, created by an import. Primary keys are added once the data is in.
CREATE EXTENSION IF NOT EXISTS postgis;
CREATE SCHEMA osm;

-- One row: where the database is in its replication stream.
CREATE TABLE osm.state (
    -- The identity of the state this database follows, made by its import: the state refuses a database with another
    id        int8        NOT NULL,
    -- The format of this schema
    version   int4        NOT NULL,
    -- The state's revision of the last batch applied; the import is revision 1
    rev       int4        NOT NULL,
    -- The replication stream's base URL, and the last sequence applied from it
    url       text,
    sequence  int8        NOT NULL,
    timestamp timestamptz,
    -- The layout of `osm.nodes` and `osm.ways`: 'packed' or 'plain'
    tables    text        NOT NULL
);

-- One row per revision: the import, then each update batch.
CREATE TABLE osm.batches (
    rev            int4 PRIMARY KEY,
    first_sequence int8        NOT NULL,
    last_sequence  int8        NOT NULL,
    timestamp      timestamptz,
    applied_at     timestamptz NOT NULL DEFAULT now(),
    nodes          int8        NOT NULL,
    ways           int8        NOT NULL,
    relations      int8        NOT NULL
);

-- Tagged nodes. Untagged nodes are only in the state's node file.
CREATE TABLE {nodes} (
    id        int8  NOT NULL,
    changeset int8,
    ts        timestamptz,
    version   int4,
    rev       int4  NOT NULL,
    tags      jsonb NOT NULL,
    -- The location
    geom      {point}
) WITH (autovacuum_enabled = off);

-- Every way. `minor` counts the changes of its geometry since its version: a node of it moved or was deleted.
CREATE TABLE {ways} (
    id        int8   NOT NULL,
    changeset int8,
    ts        timestamptz,
    version   int4,
    minor     int4   NOT NULL,
    rev       int4   NOT NULL,
    tags      jsonb  NOT NULL,
    nodes     {ids}  NOT NULL,
    -- The line, one point per node; NULL when a node is missing or the way has fewer than two
    geom      {line}
) WITH (autovacuum_enabled = off);

-- Every relation, with its members as three arrays of the same length.
CREATE TABLE osm.relations (
    id           int8     NOT NULL,
    changeset    int8,
    ts           timestamptz,
    version      int4,
    rev          int4     NOT NULL,
    tags         jsonb    NOT NULL,
    -- n, w or r
    member_types "char"[] NOT NULL,
    member_ids   int8[]   NOT NULL,
    member_roles text[]   NOT NULL
) WITH (autovacuum_enabled = off);

-- Every row change of the three tables after the import.
CREATE TABLE osm.changes (
    id     int8   NOT NULL,
    rev    int4   NOT NULL,
    -- n, w or r
    kind   "char" NOT NULL,
    -- u: written (created or changed), d: deleted, g: a way's geometry changed by its nodes
    action "char" NOT NULL
);
CREATE INDEX ON osm.changes (rev);

-- When packed: `osm.geom`, `osm.node_ids`, and the views `osm.nodes` and `osm.ways` of the tables above that decode
-- `geom` and `nodes`
{views}
