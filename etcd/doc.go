// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

// Package etcd keeps tenure groups in etcd v3 through go.etcd.io/etcd/client/v3: a Store keeps a
// group's sessions, shard records and slots, and a Members keeps one member of a group and
// follows the others. Every session and member expires with an etcd lease, which the etcd leader
// measures on its own clock, never by a member's clock.
//
// A group is the keys under one prefix, followed by "/". Create the *clientv3.Client with the
// endpoints, credentials and TLS of the cluster, and pass it with the prefix to NewStore and
// NewMembers; neither ever closes it. It needs etcd 3.5 or later.
//
// # Names
//
// A space, a member ID and a holder are each 1 to 255 bytes of valid UTF-8 without a zero byte.
// A space and a member ID hold no "/", and a space is none of the names tenure keeps for itself:
// generation, member, request, slot and slots. A holder's member ID is the text before its first
// "/", or all of it, and must be a valid member ID. Shards are 0 or more, slots 0 to 9999 and
// slot counts 0 to 10000. CheckNames reports a space or a member ID that a Store or a Members
// cannot hold.
//
// # Sessions and the server clock
//
// A holder's session is one etcd lease, of LeaseDuration rounded up to a whole second and at
// least one second (etcd may raise it to its minimum TTL), with a session key attached to it.
// The holder's shard and slot keys are attached to the same lease, so etcd deletes them when the
// lease expires or is revoked; a shard's term lives in a key with no lease, which expiry never
// loses. KeepAlive opens a session, revoking the lease of every other session of the same member
// ID first, and then renews its lease with one keep-alive request each time. A session is lost
// for good once etcd no longer has its lease, or once its holder has not renewed it within
// LeaseDuration after sending its latest renewal. CloseSession revokes the lease, clears the
// holder from the shard records that still name it, keeping their terms, and ends the session
// for good in its Store.
//
// So expiry is measured on one clock, the etcd leader's monotonic clock, which counts a lease
// for at least LeaseDuration from when the leader processed its grant or renewal, while the
// holder counts its RenewDeadline on its own monotonic clock from before it sent that request. A
// holder therefore stops using its shards before any other holder can take them when
//
//	RenewDeadline × (1 + ρ) < LeaseDuration × (1 − ρ)
//
// that is, when ρ is below the Timing's DriftBound, (LeaseDuration − RenewDeadline) /
// (LeaseDuration + RenewDeadline). Here ρ bounds how far the rate of the member's monotonic
// clock and the rate of the etcd leader's monotonic clock may each differ from real time. A
// change of leader only extends leases, as the new leader renews every lease, and stepping the
// wall clock of a member or of an etcd server changes nothing.
//
// # Shard records
//
// A shard record is two keys: a holder key, attached to the holder's session lease, and a term
// key with no lease, which holds the term and the holder of the latest grant until a Release or
// a CloseSession clears the holder. Acquire refuses the shard while a holder key names another
// holder, and grants it in a transaction that fails when either key changed since Acquire read
// it, so of racing grants at most one commits. A lease's expiry deletes the holder key alone: the
// record goes on naming its holder, at the same Version, while any live holder may take it. etcd
// deletes an expired lease's keys up to half a second after the lease ends, so an Acquire that
// finds the holder key of a lease with under a second left reads again for up to two seconds.
// Versions are etcd revisions: a record's Version is the revision of its latest write.
//
// WatchHolders follows every shard record of the group with one etcd watch of the shard keys,
// from the revision of a read it makes first, and sends each write as the record after it, in
// commit order. As a lease's expiry changes no record, it sends nothing. Rather than skip a
// change, a channel is closed when its buffer of 1024 values is full and when the watch fails,
// ends or starts at a revision etcd has compacted.
//
// # Slots
//
// The slot count is a key with no lease, and each held slot is a key naming its holder, attached
// to the holder's session lease, so a slot is free once that lease expires or is revoked.
// ClaimSlot claims the lowest free slot below the count in a transaction that fails when the
// count or any slot key changed since ClaimSlot read them; like Acquire, it waits up to two
// seconds for a slot whose holder's lease has under a second left.
//
// # Membership
//
// A Members that joined keeps its member record, the same JSON document the Kubernetes adapter
// uses, in a member key attached to an etcd lease of its own, of LeaseDuration rounded up to a
// whole second, separate from store sessions: Join knows the member ID but not the holder, and a
// process that only routes publishes nothing. The client's keep-alive stream renews the lease,
// and the Members watches its own key. When the lease is lost or the key deleted before Leave,
// the Members writes its key again with a new lease at once, and then every RetryPeriod of
// WithTiming's Timing until it succeeds, logging each failure at Warn. A member whose process
// stops leaves the group when its lease expires, LeaseDuration after its latest renewal.
//
// Watch works with or without Join: it reads the group's members and slots in one transaction,
// then follows them with etcd watches from that read's revision while a channel is open, and
// reads them again after a watch fails. A view comes only when the members or the slots differ
// from the latest view. Leave revokes the lease, which deletes the key, delivers a view without
// the member to every open channel, closes them and stops every goroutine of the Members before
// it returns.
//
// # Configuration
//
// NewStore and NewMembers never fail and send no request. Each records the first problem it
// finds with its arguments, and every method then returns that error before doing anything else.
// Every request goes through the KV, Lease and Watcher fields of the client, read at the time of
// the request, so a caller may wrap them, for example to count requests.
package etcd
