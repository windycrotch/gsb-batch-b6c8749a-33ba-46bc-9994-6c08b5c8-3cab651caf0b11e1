package blog

import (
	"testing"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

func TestParsePointerToken(t *testing.T) {
	id := primitive.NewObjectID()
	idHex := id.Hex()

	cases := []struct {
		name      string
		token     string
		wantKind  byte
		wantID    string
		wantRev   int64
		wantOK    bool
	}{
		{"live", liveToken(id, 7), tokenLive, idHex, 7, true},
		{"tombstone", tombstoneToken(id, 42), tokenTombstone, idHex, 42, true},
		{"rev one", liveToken(id, 1), tokenLive, idHex, 1, true},
		{"empty", "", 0, "", 0, false},
		{"garbage", "not-a-token", 0, "", 0, false},
		{"bad kind", "X" + idHex + ":3", 0, "", 0, false},
		{"bad id", "Ldeadbeef:3", 0, "", 0, false},
		{"missing rev", "L" + idHex + ":", 0, "", 0, false},
		{"zero rev", "L" + idHex + ":0", 0, "", 0, false},
		{"negative rev", "L" + idHex + ":-5", 0, "", 0, false},
		{"truncated", "L" + idHex[:20] + ":3", 0, "", 0, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			kind, gotID, rev, ok := parsePointerToken(tc.token)
			if ok != tc.wantOK {
				t.Fatalf("ok = %v, want %v (token=%q)", ok, tc.wantOK, tc.token)
			}
			if !tc.wantOK {
				return
			}
			if kind != tc.wantKind || gotID != tc.wantID || rev != tc.wantRev {
				t.Fatalf("parsed=(%q,%q,%d), want=(%q,%q,%d)", kind, gotID, rev, tc.wantKind, tc.wantID, tc.wantRev)
			}
		})
	}
}

func TestTokenRoundTripAcrossRevisions(t *testing.T) {
	id := primitive.NewObjectID()
	// Monotonic tokens must sort by encoded revision via the trailing integer
	// the Lua max script matches.
	prev := ""
	for rev := int64(1); rev <= 1000; rev++ {
		tok := liveToken(id, rev)
		kind, gotID, parsedRev, ok := parsePointerToken(tok)
		if !ok || kind != tokenLive || gotID != id.Hex() || parsedRev != rev {
			t.Fatalf("round trip failed at rev %d: %q ok=%v", rev, tok, ok)
		}
		if prev != "" {
			_, _, prevRev, _ := parsePointerToken(prev)
			if parsedRev <= prevRev {
				t.Fatalf("revisions not monotonic: %d after %d", parsedRev, prevRev)
			}
		}
		prev = tok
	}
}
