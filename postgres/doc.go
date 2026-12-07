// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

// Package postgres keeps tenure groups in PostgreSQL through database/sql: a Store keeps a
// group's sessions, shard records and slots, a Members keeps one member of a group and follows
// the others, and Fence and Check make a stale owner's writes fail when a shard's state lives in
// PostgreSQL too. Every session and member expires by the database server's clock, now(), never
// by a member's clock.
//
// The package imports no driver. Open the *sql.DB with any PostgreSQL driver for database/sql,
// such as github.com/jackc/pgx/v5/stdlib, and run Schema once to create the tables. It needs
// PostgreSQL 14 or later.
//
// # Names
//
// A group, a space, a member ID and a holder are each 1 to 255 bytes of valid UTF-8 without a
// zero byte. A space and a member ID hold no "/", and a space is none of the names tenure keeps
// for itself: generation, member, request, slot and slots. A holder's member ID is the text
// before its first "/", or all of it, and must be a valid member ID. Shards are 0 or more, slots
// 0 to 9999 and slot counts 0 to 10000. CheckNames reports a space or a member ID that a Store
// or a Members cannot hold.
//
// # Sessions and the database clock
//
// A holder's session is a row of tenure_sessions. KeepAlive opens it, ending every other session
// of the same member ID in the same transaction, and then renews it, each time setting its
// expiry to now() of the database plus the LeaseDuration of the Timing passed. Another holder
// may take the holder's shards once now() of its own transaction has passed that expiry. A
// renewal that comes too late fails, and the session stays lost; CloseSession ends a session for
// good. Session rows that expired long ago are deleted; see WithGC.
//
// So expiry is measured on one clock, the database server's, while the holder counts its
// RenewDeadline on its own monotonic clock from before it sent the renewal that the database
// stamped. A holder therefore stops using its shards before any other holder can take them when
//
//	RenewDeadline × (1 + ρ) < LeaseDuration × (1 − ρ)
//
// that is, when ρ is below the Timing's DriftBound, (LeaseDuration − RenewDeadline) /
// (LeaseDuration + RenewDeadline). Here ρ bounds how far the rate of the member's monotonic
// clock and the rate of the database server's clock may each differ from real time. The bound
// also needs the database server's clock never to be stepped, for example by an NTP correction,
// and every Store of a group to use the same server: a failover to a replica whose clock differs
// breaks it for the sessions open at the time.
//
// # Membership
//
// A Members that joined keeps its member record, the same JSON document the Kubernetes adapter
// uses, in a row of tenure_members, separate from store sessions: Join knows the member ID but
// not the holder, and a process that only routes publishes nothing. A heartbeat every RetryPeriod
// of WithTiming's Timing keeps the row live for LeaseDuration by now() of the database. Watch
// works with or without Join: it reads the group in one transaction every WithPollInterval while
// a channel is open, and delivers a view only when the members or the slots differ from the
// latest view. Member rows that expired long ago are deleted; see WithGC.
//
// # Configuration
//
// NewStore and NewMembers never fail and run no statement. Each records the first problem it
// finds with its arguments, and every method then returns that error before doing anything else.
package postgres
