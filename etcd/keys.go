// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package etcd

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/hmdsefi/tenure/core"
)

// The key layout under the prefix P (ETC-020).
//
//	key                          lease                          value
//	P/session/<holder>           the session's lease            empty
//	P/shard/<space>/<shard>      the holder's session lease     <term> <holder>      (holder key)
//	P/shard/<space>/<shard>/term none                           <term> <holder>, or <term> once
//	                                                            cleared              (term key)
//	P/slots                      none                           <count>
//	P/slot/<n>                   the holder's session lease     <holder>
//	P/member/<id>                the Members' own lease         the member record's JSON
//
// Numbers are decimal with no sign and no leading zero ("0" alone is zero): a term is 1 to
// math.MaxUint64, a shard 0 to math.MaxInt, a slot 0 to maxSlot and a count 0 to maxSlots. Every
// key has a builder and a parser below, and so does every value but the member record's
// (encode.go). A key parser reports whether the key has its form; a key under P/shard/ of neither
// shard form is outside the layout, and Holdings, WatchHolders and CloseSession ignore it. A
// value parser fails with invalidValue.

// Path segments of the layout.
const (
	sessionDir = "/session/"
	shardDir   = "/shard/"
	termSuffix = "/term"
	slotsName  = "/slots"
	slotDir    = "/slot/"
	memberDir  = "/member/"
)

// invalidValue returns the error of a value v of key that does not parse (ETC-020).
func invalidValue(key, v string) error {
	return fmt.Errorf("etcd: key %s: invalid value %q", key, v)
}

// isNumber reports whether s is in the layout's number form: decimal digits with no sign and no
// leading zero.
func isNumber(s string) bool {
	if s == "" || len(s) > 1 && s[0] == '0' {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// parseInt parses s in the layout's number form and reports whether it is one and at most limit.
func parseInt(s string, limit int) (int, bool) {
	if !isNumber(s) {
		return 0, false
	}
	n, err := strconv.Atoi(s)
	if err != nil || n > limit {
		return 0, false
	}
	return n, true
}

// parseTerm parses a term in the layout's number form, 1 to math.MaxUint64.
func parseTerm(s string) (core.Term, bool) {
	if !isNumber(s) {
		return 0, false
	}
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil || n == 0 {
		return 0, false
	}
	return core.Term(n), true
}

// Session keys.

// sessionPrefix returns P/session/, the prefix of every session key.
func sessionPrefix(p string) string { return p + sessionDir }

// sessionKey returns P/session/<holder>, the session key of holder.
func sessionKey(p, holder string) string { return p + sessionDir + holder }

// incarnationPrefix returns P/session/<member>/, the prefix of the session keys of member's
// holders that have an incarnation; the session key of the holder member itself is
// sessionKey(p, member).
func incarnationPrefix(p, member string) string { return p + sessionDir + member + "/" }

// parseSessionKey returns the holder of a session key.
func parseSessionKey(p, key string) (holder string, ok bool) {
	holder, ok = strings.CutPrefix(key, p+sessionDir)
	if !ok || holderDetail(holder) != "" {
		return "", false
	}
	return holder, true
}

// sessionValue is the value of every session key.
const sessionValue = ""

// parseSessionValue checks the value of the session key key.
func parseSessionValue(key, v string) error {
	if v != sessionValue {
		return invalidValue(key, v)
	}
	return nil
}

// Shard keys.

// shardPrefix returns P/shard/, the prefix of every shard key.
func shardPrefix(p string) string { return p + shardDir }

// spacePrefix returns P/shard/<space>/, the prefix of the shard keys of space.
func spacePrefix(p, space string) string { return p + shardDir + space + "/" }

// holderKey returns P/shard/<space>/<shard>, the holder key of a shard.
func holderKey(p, space string, shard int) string {
	return spacePrefix(p, space) + strconv.Itoa(shard)
}

// termKey returns P/shard/<space>/<shard>/term, the term key of a shard.
func termKey(p, space string, shard int) string { return holderKey(p, space, shard) + termSuffix }

// shardKey is a parsed holder key or term key.
type shardKey struct {
	space string
	shard int
	// term is set for a term key, clear for a holder key.
	term bool
}

// parseShardKey parses a holder key or a term key. Any other key, also one under P/shard/, has
// neither form.
func parseShardKey(p, key string) (shardKey, bool) {
	rest, ok := strings.CutPrefix(key, p+shardDir)
	if !ok {
		return shardKey{}, false
	}
	space, rest, ok := strings.Cut(rest, "/")
	if !ok || spaceDetail(space) != "" {
		return shardKey{}, false
	}
	num, suffix, hasSuffix := strings.Cut(rest, "/")
	if hasSuffix && "/"+suffix != termSuffix {
		return shardKey{}, false
	}
	n, ok := parseInt(num, math.MaxInt)
	if !ok {
		return shardKey{}, false
	}
	return shardKey{space: space, shard: n, term: hasSuffix}, true
}

// recordValue returns "<term> <holder>", the value of a holder key, and of a term key after a
// grant.
func recordValue(term core.Term, holder string) string {
	return strconv.FormatUint(uint64(term), 10) + " " + holder
}

// clearedValue returns "<term>", the value of a term key whose holder was cleared.
func clearedValue(term core.Term) string { return strconv.FormatUint(uint64(term), 10) }

// parseHolderValue parses the value of the holder key key: a term, one space and a holder.
func parseHolderValue(key, v string) (core.Term, string, error) {
	num, holder, ok := strings.Cut(v, " ")
	if !ok {
		return 0, "", invalidValue(key, v)
	}
	term, ok := parseTerm(num)
	if !ok || holderDetail(holder) != "" {
		return 0, "", invalidValue(key, v)
	}
	return term, holder, nil
}

// parseTermValue parses the value of the term key key: a holder key's value, or a term alone,
// for which the holder is "".
func parseTermValue(key, v string) (core.Term, string, error) {
	if !strings.Contains(v, " ") {
		term, ok := parseTerm(v)
		if !ok {
			return 0, "", invalidValue(key, v)
		}
		return term, "", nil
	}
	return parseHolderValue(key, v)
}

// Slot keys.

// slotsKey returns P/slots, the key of the slot count.
func slotsKey(p string) string { return p + slotsName }

// slotPrefix returns P/slot/, the prefix of every slot key.
func slotPrefix(p string) string { return p + slotDir }

// slotKey returns P/slot/<n>, the key of slot n.
func slotKey(p string, n int) string { return p + slotDir + strconv.Itoa(n) }

// parseSlotKey returns the slot of a slot key.
func parseSlotKey(p, key string) (int, bool) {
	num, ok := strings.CutPrefix(key, p+slotDir)
	if !ok {
		return 0, false
	}
	return parseInt(num, maxSlot)
}

// countValue returns "<count>", the value of P/slots.
func countValue(count int) string { return strconv.Itoa(count) }

// parseCountValue parses the value of P/slots, whose key is key.
func parseCountValue(key, v string) (int, error) {
	n, ok := parseInt(v, maxSlots)
	if !ok {
		return 0, invalidValue(key, v)
	}
	return n, nil
}

// slotValue returns "<holder>", the value of a slot key.
func slotValue(holder string) string { return holder }

// parseSlotValue parses the value of the slot key key: a holder.
func parseSlotValue(key, v string) (string, error) {
	if holderDetail(v) != "" {
		return "", invalidValue(key, v)
	}
	return v, nil
}

// Member keys.

// memberPrefix returns P/member/, the prefix of every member key.
func memberPrefix(p string) string { return p + memberDir }

// memberKey returns P/member/<id>, the key of member id.
func memberKey(p, id string) string { return p + memberDir + id }

// parseMemberKey returns the member ID of a member key.
func parseMemberKey(p, key string) (string, bool) {
	id, ok := strings.CutPrefix(key, p+memberDir)
	if !ok || memberDetail(id) != "" {
		return "", false
	}
	return id, true
}
