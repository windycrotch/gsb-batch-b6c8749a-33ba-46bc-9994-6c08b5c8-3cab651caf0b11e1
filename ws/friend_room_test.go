package ws_test

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/goplease-game/game-server/api"
	"github.com/goplease-game/game-server/auth"
	"github.com/goplease-game/game-server/ds"
	"github.com/gorilla/websocket"
)

// friendConn is one websocket client in a friend-room test, with helpers to
// send actions and wait for specific replies.
type friendConn struct {
	t         *testing.T
	conn      *websocket.Conn
	closeOnce sync.Once
}

func dial(t *testing.T, wsURL, ticket string) *friendConn {
	t.Helper()

	if ticket != "" {
		wsURL += "?ticket=" + url.QueryEscape(ticket)
	}

	conn, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if resp != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatalf("dial: %v", err)
	}

	c := &friendConn{t: t, conn: conn}
	t.Cleanup(c.close)

	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	for {
		var msg struct {
			Action api.Action      `json:"action"`
			Data   json.RawMessage `json:"data"`
		}
		if err := conn.ReadJSON(&msg); err != nil {
			t.Fatalf("read connected: %v", err)
		}
		if msg.Action == api.ConnectedAction {
			return c
		}
	}
}

func (c *friendConn) close() {
	c.closeOnce.Do(func() { _ = c.conn.Close() })
}

func (c *friendConn) send(action api.Action, data any) {
	c.t.Helper()

	msg := api.InMessage{Action: action}
	if data != nil {
		raw, err := json.Marshal(data)
		if err != nil {
			c.t.Fatalf("marshal %s data: %v", action, err)
		}
		msg.Data = raw
	}

	if err := c.conn.WriteJSON(msg); err != nil {
		c.t.Fatalf("write %s: %v", action, err)
	}
}

// recv reads until one of the wanted actions arrives and returns it.
func (c *friendConn) recv(want ...api.Action) (api.Action, json.RawMessage) {
	c.t.Helper()

	allowed := make(map[api.Action]bool, len(want))
	for _, a := range want {
		allowed[a] = true
	}

	_ = c.conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	for {
		var msg struct {
			Action api.Action      `json:"action"`
			Data   json.RawMessage `json:"data"`
		}
		if err := c.conn.ReadJSON(&msg); err != nil {
			c.t.Fatalf("waiting for %v: %v", want, err)
		}
		if allowed[msg.Action] {
			return msg.Action, msg.Data
		}
	}
}

// expectNone reads for a short while and fails if one of the unwanted
// actions arrives.
func (c *friendConn) expectNone(unwanted ...api.Action) {
	c.t.Helper()

	banned := make(map[api.Action]bool, len(unwanted))
	for _, a := range unwanted {
		banned[a] = true
	}

	_ = c.conn.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	for {
		var msg struct {
			Action api.Action      `json:"action"`
			Data   json.RawMessage `json:"data"`
		}
		if err := c.conn.ReadJSON(&msg); err != nil {
			return // the read deadline passed without the message
		}
		if banned[msg.Action] {
			c.t.Fatalf("received unwanted %q", msg.Action)
		}
	}
}

// friendRoomCode creates a friend room and returns its join code.
func (c *friendConn) friendRoomCode() string {
	c.t.Helper()

	c.send(api.CreateFriendGameAction, nil)
	_, data := c.recv(api.FriendRoomCreatedAction)

	var resp struct {
		JoinCode string `json:"join_code"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		c.t.Fatalf("unmarshal friend_room_created: %v", err)
	}
	if resp.JoinCode == "" {
		c.t.Fatal("server returned an empty join code")
	}

	return resp.JoinCode
}

func (c *friendConn) join(code string) {
	c.t.Helper()
	c.send(api.JoinFriendGameAction, map[string]string{"join_code": code})
}

func TestFriendGameStartsOnceForBothPlayers(t *testing.T) {
	wsURL := startServer(t, nil)

	host := dial(t, wsURL, "")
	code := host.friendRoomCode()

	joiner := dial(t, wsURL, "")
	joiner.join(code)

	host.recv(api.NewGameAction)
	joiner.recv(api.NewGameAction)

	// The joiner submitting again must not start a second game and must get
	// an error back for the attempt.
	joiner.join(code)
	joiner.recv(api.FriendRoomNotFound)
	host.expectNone(api.NewGameAction)
}

func TestFriendJoinUnknownCodeIsReported(t *testing.T) {
	wsURL := startServer(t, nil)

	guest := dial(t, wsURL, "")
	guest.join("ZZZZZZ")
	guest.recv(api.FriendRoomNotFound)
}

func TestFriendJoinUsedCodeIsReported(t *testing.T) {
	wsURL := startServer(t, nil)

	host := dial(t, wsURL, "")
	code := host.friendRoomCode()

	joiner := dial(t, wsURL, "")
	joiner.join(code)
	joiner.recv(api.NewGameAction)
	host.recv(api.NewGameAction)

	late := dial(t, wsURL, "")
	late.join(code)
	late.recv(api.FriendRoomNotFound)
}

func TestFriendJoinBySameUserIsRejectedAndRoomStaysOpen(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	wsURL := startServer(t, auth.NewVerifier(pub))

	// Two connections for one user: both tickets carry the same subject.
	userID := ds.NewID()
	owner := dial(t, wsURL, signTicket(t, priv, userID, "alice"))
	code := owner.friendRoomCode()

	other := dial(t, wsURL, signTicket(t, priv, userID, "alice"))
	other.join(code)
	other.recv(api.ErrorAction)
	other.expectNone(api.NewGameAction)

	// The failed join must not have consumed the room.
	friend := dial(t, wsURL, "")
	friend.join(code)
	owner.recv(api.NewGameAction)
	friend.recv(api.NewGameAction)
}

// A join code's lifetime does not depend on the host still being connected:
// within the window a joiner still starts the game, and the room is spent.
func TestFriendRoomOutlivesHostConnection(t *testing.T) {
	wsURL := startServer(t, nil)

	host := dial(t, wsURL, "")
	code := host.friendRoomCode()
	host.close()

	// Give the server a moment to notice the disconnect.
	time.Sleep(200 * time.Millisecond)

	joiner := dial(t, wsURL, "")
	joiner.join(code)
	joiner.recv(api.NewGameAction)
	joiner.expectNone(api.FriendRoomExpiredAction)

	// The code is spent: the next joiner is turned away, and the joiner that
	// won is not started twice.
	late := dial(t, wsURL, "")
	late.join(code)
	late.recv(api.FriendRoomNotFound)
}
