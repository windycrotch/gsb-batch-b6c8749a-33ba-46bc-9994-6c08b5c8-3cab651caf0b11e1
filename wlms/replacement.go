package main

import "log"

// This file implements the player-identity replacement state machine that is
// shared by the modern LOGIN+nonce reconnect flow and the legacy RELOGIN
// command flow.
//
// Invariants enforced here:
//
//   - While a replacement probe is pending, the newcomer is not in the client
//     list yet, so the old connection is the only public representation of the
//     identity.
//   - The probe verdict is delivered exactly once via an atomic swap of the
//     pending relation. A packet from the old connection means it is still
//     alive and the newcomer is rejected with CONNECTION_STILL_ALIVE; a failed
//     fast ping (or a closed read stream) confirms the old connection is dead
//     and the newcomer takes over.
//   - The takeover only inherits a room that is still registered. Room closure
//     and replacement completion serialize the list-membership decision with
//     Server.mu, and AddClient re-validates the inherited room, so a closed
//     room can never be re-attached to the successor.
//   - The replaced connection's late cleanup only touches itself. Its pending
//     relation and room pointer are cleared when the takeover completes, so a
//     delayed packet or deferred forget timer can never kick the new connection.

// ResolveReplacementProbe is invoked from the probed (old) connection's receive
// loop after a packet arrived while a fast-ping replacement probe is pending.
// Any such packet proves the old connection is still responsive.
func (s *Server) ResolveReplacementProbe(old *Client) {
	// Consume the relation exactly once.
	newcomer := old.pendingLogin.Swap(nil)
	if newcomer == nil {
		// Late packet after the replacement was already completed or resolved.
		return
	}

	if !newcomer.modernReplacement.Load() && newcomer.replaceCandidates == nil {
		// Legacy RELOGIN path: the old connection answered the probe, so the
		// relogin request is refused and the new connection is closed.
		log.Printf("Replacement probe for %s answered by the old connection; rejecting legacy relogin", old.Name())
		newcomer.SendPacket("ERROR", "RELOGIN", "CONNECTION_STILL_ALIVE")
		newcomer.Disconnect(s)
		return
	}

	if newcomer.State() != HANDSHAKE {
		// The newcomer already finished logging in through the timeout path;
		// this is a stale packet from the replaced connection.
		return
	}

	if old.Name() == newcomer.Name() {
		// Same identity: the confirmed-live old connection remains the single
		// lobby entry. Reject the newcomer with the established reason code and
		// close its connection.
		log.Printf("Same-identity replacement for %s denied: the old connection answered the probe", old.Name())
		newcomer.SendPacket("ERROR", "LOGIN", "CONNECTION_STILL_ALIVE")
		newcomer.Disconnect(s)
		return
	}

	// Same nonce but a different requested/assigned name: preserve the original
	// multi-candidate traversal by checking the next candidate.
	newcomer.checkCandidates(s)
}

// CompleteModernReplacement finalizes a LOGIN+nonce replacement after the old
// connection failed the fast probe or its read stream ended. It transfers the
// old identity (name and, when still live, room membership) to the newcomer
// and completes the newcomer's login.
func (s *Server) CompleteModernReplacement(old, newcomer *Client) {
	// Claim any still-pending relation (the timer/stream path already swapped
	// it; direct interleaving tests may call this with the relation intact).
	old.pendingLogin.Swap(nil)

	name := old.Name()
	oldGame := old.Game()

	// Decide room inheritance against the live room list under the server
	// lock. CloseGame removes the instance and marks it closed under the same
	// lock, so this check and the closure are mutually ordered.
	var inherited *Game
	s.mu.Lock()
	if oldGame != nil && !oldGame.IsClosed() && s.gameRegisteredLocked(oldGame) {
		inherited = oldGame
	}
	s.mu.Unlock()

	// Detach the old connection from the room. The successor owns the
	// membership under the same player name; the old connection's later
	// teardown must not terminate the inherited room.
	old.game.Store(nil)

	// Publish the handover. AddClient re-validates the room under the lock and
	// CloseGame detaches listed clients, which covers every ordering of the
	// two transitions.
	newcomer.userName = name
	newcomer.game.Store(inherited)

	if newcomer.State() != HANDSHAKE {
		log.Printf("Replacement newcomer for %s already logged in; skipping completion", name)
		return
	}

	if inherited != nil {
		inherited.AddPlayer(name)
	}

	// Pointer-based removal: removes the old connection object only.
	s.RemoveClient(old)

	// loginDone sends LOGIN/TIME to the newcomer, adds it to the list (with a
	// final live-room validation) and broadcasts the consistent CLIENTS_UPDATE.
	if err := newcomer.loginDone(s); err != nil {
		log.Printf("Failed to finish replacement login for %s: %v", name, err)
	}
}

// IsReplacementPending reports whether the connection is currently waiting for
// the verdict of a replacement probe (used by tests and diagnostics).
func (c *Client) IsReplacementPending() bool {
	return c.pendingLogin.Load() != nil
}
