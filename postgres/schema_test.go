// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package postgres

import (
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"testing"
)

// wantSchema is PGS-010's text, which Schema returns byte for byte.
const wantSchema = `CREATE TABLE IF NOT EXISTS tenure_sessions (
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

// wantColumns are the tables' columns as information_schema.columns lists them: table, column,
// data type and nullability, by table and position.
var wantColumns = []string{
	"tenure_fences.space text NO",
	"tenure_fences.shard bigint NO",
	"tenure_fences.term bigint NO",
	"tenure_members.grp text NO",
	"tenure_members.id text NO",
	"tenure_members.record text NO",
	"tenure_members.lease_ms bigint NO",
	"tenure_members.renewed_at timestamp with time zone NO",
	"tenure_members.expires_at timestamp with time zone NO",
	"tenure_sessions.grp text NO",
	"tenure_sessions.holder text NO",
	"tenure_sessions.member text NO",
	"tenure_sessions.lease_ms bigint NO",
	"tenure_sessions.renewed_at timestamp with time zone NO",
	"tenure_sessions.expires_at timestamp with time zone NO",
	"tenure_shards.grp text NO",
	"tenure_shards.space text NO",
	"tenure_shards.shard bigint NO",
	"tenure_shards.holder text NO",
	"tenure_shards.term bigint NO",
	"tenure_shards.version bigint NO",
	"tenure_slot_counts.grp text NO",
	"tenure_slot_counts.slots integer NO",
	"tenure_slots.grp text NO",
	"tenure_slots.slot integer NO",
	"tenure_slots.holder text NO",
}

// TestATPGS01Schema checks PGS-010: Schema returns its text byte for byte, runs again without
// error, and leaves the six tables with their columns and types, and the sequence, in the test's
// schema. The acceptance test's steps were written from the issue's text: the original text is
// unavailable.
func TestATPGS01Schema(t *testing.T) {
	d := newDB(t) // ran Schema once
	if got := Schema(); got != wantSchema {
		t.Fatalf("Schema() =\n%s\nwant\n%s", got, wantSchema)
	}
	d.exec(t, Schema())
	d.exec(t, Schema())

	rows, err := d.raw.QueryContext(t.Context(), `SELECT table_name, column_name, data_type, is_nullable
		FROM information_schema.columns WHERE table_schema = $1 ORDER BY table_name, ordinal_position`, d.schema)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for rows.Next() {
		var table, column, typ, nullable string
		if err := rows.Scan(&table, &column, &typ, &nullable); err != nil {
			t.Fatal(err)
		}
		got = append(got, fmt.Sprintf("%s.%s %s %s", table, column, typ, nullable))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, wantColumns) {
		t.Errorf("columns:\n  %s\nwant:\n  %s", strings.Join(got, "\n  "), strings.Join(wantColumns, "\n  "))
	}

	var seq, typ string
	err = d.raw.QueryRowContext(t.Context(), `SELECT sequence_name, data_type FROM information_schema.sequences
		WHERE sequence_schema = $1`, d.schema).Scan(&seq, &typ)
	if err != nil {
		t.Fatalf("sequence: %v", err)
	}
	if seq != "tenure_shard_versions" || typ != "bigint" {
		t.Errorf("sequence %s %s, want tenure_shard_versions bigint", seq, typ)
	}
}

// TestATPGS02NoDriverImport checks that the package imports no PostgreSQL driver: go list -deps
// lists no package under github.com/jackc/ or github.com/lib/pq.
func TestATPGS02NoDriverImport(t *testing.T) {
	out, err := exec.CommandContext(t.Context(), "go", "list", "-deps", "github.com/hmdsefi/tenure/postgres").Output()
	if err != nil {
		t.Fatalf("go list -deps: %v", err)
	}
	deps := strings.Fields(string(out))
	if !slices.Contains(deps, "database/sql") || !slices.Contains(deps, "github.com/hmdsefi/tenure") {
		t.Fatalf("go list -deps lists neither database/sql nor github.com/hmdsefi/tenure: %v", deps)
	}
	for _, p := range deps {
		if strings.HasPrefix(p, "github.com/jackc/") || p == "github.com/lib/pq" || strings.HasPrefix(p, "github.com/lib/pq/") {
			t.Errorf("the package depends on %s", p)
		}
	}
}
