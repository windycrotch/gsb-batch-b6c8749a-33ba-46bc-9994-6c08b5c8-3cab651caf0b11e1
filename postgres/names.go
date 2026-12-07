// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package postgres

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/hmdsefi/tenure/core"
)

// Name rules (PGS-040).
//
// Every name the package stores in a text column, a group, a space, a member ID or a holder, is
// 1 to maxNameLen bytes of valid UTF-8 without a zero byte, which a text column of a UTF8
// database holds as it is. A space and a member ID also hold no "/", and a space is none of
// tenure's reserved space names. A holder's member ID, the text before its first "/", passes
// the member rule. A shard is not negative, a slot is 0 to maxSlot and a slot count 0 to
// maxSlots. Each check returns the detail of the first rule broken, or "".

// maxNameLen is the longest name, in bytes.
const maxNameLen = 255

// Slot limits: slots are 0 to maxSlot, a slot count is 0 to maxSlots.
const (
	maxSlot  = 9999
	maxSlots = maxSlot + 1
)

// reservedSpaces are the space names tenure keeps for its own records.
var reservedSpaces = []string{"generation", "member", "request", "slot", "slots"}

// nameDetail returns why s is not a name, or "".
func nameDetail(s string) string {
	switch {
	case s == "":
		return "is empty"
	case len(s) > maxNameLen:
		return fmt.Sprintf("is longer than %d bytes", maxNameLen)
	case !utf8.ValidString(s):
		return "is not valid UTF-8"
	case strings.IndexByte(s, 0) >= 0:
		return "contains a zero byte"
	}
	return ""
}

// spaceDetail returns why space breaks the space rule, or "".
func spaceDetail(space string) string {
	if d := nameDetail(space); d != "" {
		return d
	}
	switch {
	case strings.Contains(space, "/"):
		return `contains "/"`
	case slices.Contains(reservedSpaces, space):
		return "is reserved"
	}
	return ""
}

// memberDetail returns why id breaks the member rule, or "".
func memberDetail(id string) string {
	if d := nameDetail(id); d != "" {
		return d
	}
	if strings.Contains(id, "/") {
		return `contains "/"`
	}
	return ""
}

// memberOf returns the member ID of holder: the text before its first "/", or all of it.
func memberOf(holder string) string {
	id, _, _ := strings.Cut(holder, "/")
	return id
}

// holderDetail returns why holder breaks the holder rule, or "".
func holderDetail(holder string) string {
	if d := nameDetail(holder); d != "" {
		return d
	}
	id := memberOf(holder)
	if d := memberDetail(id); d != "" {
		return fmt.Sprintf("member ID %q %s", id, d)
	}
	return ""
}

// shardDetail returns why shard is not a shard number, or "".
func shardDetail(shard int) string {
	if shard < 0 {
		return "is negative"
	}
	return ""
}

// slotDetail returns why slot is not a slot number, or "".
func slotDetail(slot int) string {
	switch {
	case slot < 0:
		return "is negative"
	case slot > maxSlot:
		return "is above " + strconv.Itoa(maxSlot)
	}
	return ""
}

// countDetail returns why count is not a slot count, or "".
func countDetail(count int) string {
	switch {
	case count < 0:
		return "is negative"
	case count > maxSlots:
		return "is above " + strconv.Itoa(maxSlots)
	}
	return ""
}

// termDetail returns why term is not a term a method takes, or "".
func termDetail(term core.Term) string {
	if term == 0 {
		return "is 0"
	}
	return ""
}

// argError returns a method's argument error (PGS-040): "postgres: <method>: invalid <what>
// <value>: <detail>", with value quoted when it is a string.
func argError(method, what string, value any, detail string) error {
	if s, ok := value.(string); ok {
		return fmt.Errorf("postgres: %s: invalid %s %q: %s", method, what, s, detail)
	}
	return fmt.Errorf("postgres: %s: invalid %s %v: %s", method, what, value, detail)
}

// checkNames is CheckNames of a Store or a Members whose configuration error is err.
func checkNames(err error, spaces []string, member string) error {
	if err != nil {
		return err
	}
	for _, s := range spaces {
		if d := spaceDetail(s); d != "" {
			return fmt.Errorf("postgres: invalid space %q: %s", s, d)
		}
	}
	if d := memberDetail(member); d != "" {
		return fmt.Errorf("postgres: invalid member ID %q: %s", member, d)
	}
	return nil
}
