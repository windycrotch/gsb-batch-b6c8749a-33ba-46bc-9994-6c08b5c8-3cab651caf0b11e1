// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package postgres

// schema is the DDL Schema returns (PGS-010). Every statement may run again: a table, index or
// sequence that exists is left as it is.
const schema = `CREATE TABLE IF NOT EXISTS tenure_sessions (
    grp        text        NOT NULL,
    holder     text        NOT NULL,
    member     text        NOT NULL,
    lease_ms   bigint      NOT NULL,
    renewed_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (grp, holder)
);
CREATE INDEX IF NOT EXISTS tenure_sessions_member ON tenure_sessions (grp, member);

CREATE SEQUENCE IF NOT EXISTS tenure_shard_versions AS bigint;

CREATE TABLE IF NOT EXISTS tenure_shards (
    grp     text   NOT NULL,
    space   text   NOT NULL,
    shard   bigint NOT NULL,
    holder  text   NOT NULL,
    term    bigint NOT NULL,
    version bigint NOT NULL,
    PRIMARY KEY (grp, space, shard)
);
CREATE INDEX IF NOT EXISTS tenure_shards_holder ON tenure_shards (grp, holder);

CREATE TABLE IF NOT EXISTS tenure_slot_counts (
    grp   text    NOT NULL,
    slots integer NOT NULL,
    PRIMARY KEY (grp)
);

CREATE TABLE IF NOT EXISTS tenure_slots (
    grp    text    NOT NULL,
    slot   integer NOT NULL,
    holder text    NOT NULL,
    PRIMARY KEY (grp, slot)
);
CREATE INDEX IF NOT EXISTS tenure_slots_holder ON tenure_slots (grp, holder);

CREATE TABLE IF NOT EXISTS tenure_members (
    grp        text        NOT NULL,
    id         text        NOT NULL,
    record     text        NOT NULL,
    lease_ms   bigint      NOT NULL,
    renewed_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (grp, id)
);

CREATE TABLE IF NOT EXISTS tenure_fences (
    space text   NOT NULL,
    shard bigint NOT NULL,
    term  bigint NOT NULL,
    PRIMARY KEY (space, shard)
);
`

// Schema returns the SQL that creates the tables, indexes and sequence the package uses, in the
// schema first on the connection's search_path. Run it once before the first Store or Members
// uses the database, for example as a migration, and again after an upgrade of this module: it
// creates only what is missing and changes nothing that exists. Do not run it from two
// connections at the same moment, as PostgreSQL may then fail one of them.
//
// The tables are tenure_sessions (one row per session), tenure_shards (shard records),
// tenure_slot_counts and tenure_slots (slots), tenure_members (member records) and
// tenure_fences (the fences of Fence and Check); the sequence tenure_shard_versions numbers the
// writes to shard records. Rows of every group share these tables.
func Schema() string { return schema }
