// Command e2e is the black-box acceptance driver for the matchmaking
// reliability work. It builds on the real shipped binaries (started as
// subprocesses), the real HTTP/GraphQL server, the real matchmaker one-shot
// scans, PostgreSQL and the GraphQL WebSocket subscription path.
//
// It covers, end to end:
//   - normal pairing through the GraphQL mutation + periodic scan binary
//   - rank-delta boundary (inclusive match / out-of-range stay queued)
//   - duplicate submission returning the existing request (over HTTP)
//   - cancel mutation removing a player from later scans + re-submit
//   - concurrent HTTP submissions followed by scan rounds
//   - final queue/ledger/game_user invariants
//   - each paired player receiving exactly one "matched" WS notification
//
// The runner script acceptance/run_e2e.sh builds the server binary and invokes
// this program. Environment:
//
//	E2E_DB_HOST/PORT/USER/PASSWORD/NAME (defaults match the local PG11 container)
//	E2E_SERVER_PORT (default 18099)
//	E2E_BIN          (path to the built tengen executable; required)
//	E2E_MIGRATIONS_DIR (default db/migrations, relative to cwd)
package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/database/postgres"
	"github.com/golang-migrate/migrate/v4/source/file"
	"github.com/gorilla/websocket"
	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"
)

const subQuery = `subscription { matchmakingRequestCompletions { game { id state } } }`

type e2eUser struct {
	name  string
	email string
	token string
	id    string
	ws    *wsClient
}

type checker struct {
	failures []string
}

func (c *checker) check(cond bool, format string, args ...interface{}) {
	if cond {
		fmt.Printf("  PASS: %s\n", fmt.Sprintf(format, args...))
		return
	}
	msg := fmt.Sprintf(format, args...)
	fmt.Printf("  FAIL: %s\n", msg)
	c.failures = append(c.failures, msg)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	c := &checker{}

	dbHost := envOr("E2E_DB_HOST", "127.0.0.1")
	dbPort := envOr("E2E_DB_PORT", "54398")
	dbUser := envOr("E2E_DB_USER", "tengen")
	dbPass := envOr("E2E_DB_PASSWORD", "tengen")
	dbName := envOr("E2E_DB_NAME", "tengen_e2e")
	serverPort := envOr("E2E_SERVER_PORT", "18099")
	bin := os.Getenv("E2E_BIN")
	if bin == "" {
		fmt.Println("E2E_BIN must point at the built tengen executable")
		os.Exit(2)
	}
	migrationsDir := envOr("E2E_MIGRATIONS_DIR", "db/migrations")
	if abs, err := filepath.Abs(migrationsDir); err == nil {
		migrationsDir = abs
	}
	baseURL := "http://127.0.0.1:" + serverPort

	dsn := fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=disable", dbUser, dbPass, dbHost, dbPort, dbName)
	rootDSN := fmt.Sprintf("postgres://%s:%s@%s:%s/postgres?sslmode=disable", dbUser, dbPass, dbHost, dbPort)

	// 1. Fresh database + migrations.
	fmt.Println("== preparing database", dbName)
	rootDB, err := sqlx.Connect("postgres", rootDSN)
	must(c, err, "connect to postgres maintenance DB")
	_, err = rootDB.Exec("DROP DATABASE IF EXISTS " + dbName)
	must(c, err, "drop e2e database")
	_, err = rootDB.Exec("CREATE DATABASE " + dbName)
	must(c, err, "create e2e database")
	rootDB.Close()

	db, err := sqlx.Connect("postgres", dsn)
	must(c, err, "connect to e2e database")
	driver, err := postgres.WithInstance(db.DB, &postgres.Config{})
	must(c, err, "migrate postgres driver")
	fsrc, err := (&file.File{}).Open(migrationsDir)
	must(c, err, "open migrations dir "+migrationsDir)
	migrator, err := migrate.NewWithInstance("file", fsrc, "postgres", driver)
	must(c, err, "create migrator")
	if err := migrator.Up(); err != nil && err != migrate.ErrNoChange {
		must(c, err, "apply migrations")
	}
	// NOTE: do not call migrator.Close() here: with NewWithInstance the
	// postgres driver wraps our *sqlx.DB and Close() would close it. The
	// process is short-lived and the pool is reused for all assertions.

	// 2. Start the real GraphQL server.
	fmt.Println("== starting tengen server on", baseURL)
	logPath, _ := filepath.Abs("acceptance/bin/server.log")
	logFile, err := os.Create(logPath)
	must(c, err, "create server log")
	srv := exec.Command(bin, "server")
	srv.Env = childEnv(dbHost, dbPort, dbUser, dbPass, dbName, serverPort)
	srv.Stdout = logFile
	srv.Stderr = logFile
	if err := srv.Start(); err != nil {
		fmt.Println("failed to start server:", err)
		os.Exit(2)
	}
	defer func() {
		_ = srv.Process.Kill()
		logFile.Close()
	}()

	if !waitHTTP(baseURL+"/", 20*time.Second) {
		fmt.Println("server did not become ready; tail of", logPath)
		if b, err := os.ReadFile(logPath); err == nil {
			fmt.Println(string(b[max0(len(b)-4000):]))
		}
		c.check(false, "server HTTP readiness")
		report(c)
	}
	c.check(true, "server process listening at %s", baseURL)

	// 3. Register the cast.
	users := map[string]*e2eUser{}
	register := func(key, name, email string) *e2eUser {
		token, id, err := registerUser(baseURL, name, email)
		must(c, err, "register "+email)
		u := &e2eUser{name: name, email: email, token: token, id: id}
		users[key] = u
		return u
	}
	A := register("A", "E2E Alpha", "e2e-a@tengen.io")
	B := register("B", "E2E Beta", "e2e-b@tengen.io")
	C := register("C", "E2E Charlie", "e2e-c@tengen.io")
	D := register("D", "E2E Delta", "e2e-d@tengen.io")
	E := register("E", "E2E Echo", "e2e-e@tengen.io")
	F := register("F", "E2E Foxtrot", "e2e-f@tengen.io")
	G := register("G", "E2E Golf", "e2e-g@tengen.io")
	G2 := register("G2", "E2E Golf Two", "e2e-g2@tengen.io")
	H := register("H", "E2E Hotel", "e2e-h@tengen.io")
	H2 := register("H2", "E2E Hotel Two", "e2e-h2@tengen.io")
	for i := 1; i <= 6; i++ {
		register("J"+strconv.Itoa(i), fmt.Sprintf("E2E Juliet %d", i), fmt.Sprintf("e2e-j%d@tengen.io", i))
	}
	fmt.Println("== registered 16 users")

	// 4. Open WS notification subscriptions for everyone who will pair.
	wsUsers := []*e2eUser{A, B, C, D, G, G2, H, H2}
	for _, u := range wsUsers {
		ws, err := connectWS(baseURL, u.token)
		must(c, err, "ws subscribe for "+u.email)
		u.ws = ws
	}
	time.Sleep(500 * time.Millisecond) // let subscription registrations settle

	// 5. Scenario submissions over GraphQL.
	fmt.Println("== round-1 submissions")
	submit := func(u *e2eUser, rank, delta int) string {
		var resp struct {
			CreateMatchmakingRequest *struct {
				Request struct {
					ID    string `json:"id"`
					Rank  int    `json:"rank"`
					Delta int    `json:"delta"`
					User  struct {
						ID string `json:"id"`
					} `json:"user"`
				} `json:"request"`
			} `json:"createMatchmakingRequest"`
		}
		err := gqlMutation(baseURL, u.token,
			`mutation($input: CreateMatchmakingRequestInput!){ createMatchmakingRequest(input:$input){ request { id rank delta user { id } } } }`,
			map[string]interface{}{"input": map[string]interface{}{"rank": rank, "delta": delta}}, &resp)
		must(c, err, "submit "+u.email)
		return resp.CreateMatchmakingRequest.Request.ID
	}

	submit(A, 100, 3)
	submit(B, 102, 3) // diff 2 within both deltas
	submit(C, 200, 5)
	submit(D, 205, 5) // diff exactly 5 == both deltas (boundary)
	submit(E, 300, 4)
	submit(F, 305, 5) // diff 5 > E.delta 4 -> must not pair
	idG1 := submit(G, 400, 10)
	submit(G2, 401, 10)

	// A1 over HTTP: duplicate submit for G returns the SAME request id.
	idGdup := submit(G, 400, 10)
	c.check(idGdup == idG1, "A1 duplicate submit returns existing request id (%s == %s)", idGdup, idG1)

	idH := submit(H, 500, 10)
	submit(H2, 501, 10)

	// A5: cancel H before the scan.
	var cancelResp struct {
		CancelMatchmakingRequest *struct {
			Request struct {
				ID string `json:"id"`
			} `json:"request"`
		} `json:"cancelMatchmakingRequest"`
	}
	err = gqlMutation(baseURL, H.token,
		`mutation { cancelMatchmakingRequest { request { id } } }`, nil, &cancelResp)
	must(c, err, "cancel H")
	c.check(cancelResp.CancelMatchmakingRequest.Request.ID == idH, "A5 cancel returns the cancelled request")

	// Cancel is idempotent-ish at the API boundary: a second cancel errors.
	secondCancelErr := gqlMutation(baseURL, H.token,
		`mutation { cancelMatchmakingRequest { request { id } } }`, nil, &cancelResp)
	c.check(secondCancelErr != nil, "second cancel of already-cancelled request returns an error")

	// 6. Scan round 1 (real matchmake binary, one shot).
	fmt.Println("== scan round 1")
	runScanRound(c, bin, dbHost, dbPort, dbUser, dbPass, dbName, "round1")

	// DB invariants after round 1.
	pairings := countInt(db, `SELECT count(*) FROM matchmaking_pairings`)
	c.check(pairings == 3, "round1 creates exactly 3 pairings (A-B, C-D, G-G2), got %d", pairings)

	gameOf := func(userKey string) int64 {
		u := users[userKey]
		var id int64
		// users are looked up by email because /register returns identity id.
		err := db.Get(&id, `SELECT gu.game_id FROM game_user gu JOIN users u ON u.id=gu.user_id JOIN identities i ON i.id=u.identity_id WHERE i.email=$1 ORDER BY gu.game_id LIMIT 1`, u.email)
		if err != nil {
			return -1
		}
		return id
	}
	gA, gB := gameOf("A"), gameOf("B")
	c.check(gA > 0 && gA == gB, "A and B share one game (%d)", gA)
	gC, gD := gameOf("C"), gameOf("D")
	c.check(gC > 0 && gC == gD, "C and D share the boundary game (%d)", gC)
	gG, gG2 := gameOf("G"), gameOf("G2")
	c.check(gG > 0 && gG == gG2, "G and G2 share one game (%d)", gG)
	c.check(gameOf("E") == -1, "E (outside delta) has no game")
	c.check(gameOf("F") == -1, "F (outside delta) has no game")
	c.check(gameOf("H") == -1, "H (cancelled) has no game")
	c.check(gameOf("H2") == -1, "H2 has no partner after H cancellation")

	queueEmails := queueUserEmails(db)
	c.check(containsAll(queueEmails, "e2e-e@tengen.io", "e2e-f@tengen.io", "e2e-h2@tengen.io"),
		"queue retains only E, F (out-of-range) and H2 (cancelled partner); got %v", queueEmails)
	c.check(!containsAny(queueEmails, "e2e-a@", "e2e-b@", "e2e-c@", "e2e-d@", "e2e-g@", "e2e-g2@", "e2e-h@"),
		"paired/cancelled requests are gone from the queue; got %v", queueEmails)

	// WS notifications for round-1 pairs: exactly one per player, correct game.
	expectWS(c, A, 1, gA)
	expectWS(c, B, 1, gB)
	expectWS(c, C, 1, gC)
	expectWS(c, D, 1, gD)
	expectWS(c, G, 1, gG)
	expectWS(c, G2, 1, gG2)
	expectWS(c, H, 0, 0)
	expectWS(c, H2, 0, 0)

	// 7. Round 2: H re-submits; E/F are cancelled as cleanup. Then scan.
	fmt.Println("== round-2: H resubmits, E/F cancel")
	idH2new := submit(H, 500, 10)
	c.check(idH2new != idH, "H re-submission creates a fresh request after cancel")
	for _, key := range []string{"E", "F"} {
		u := users[key]
		var resp struct {
			Cancel *struct {
				Request struct {
					ID string `json:"id"`
				} `json:"request"`
			} `json:"cancelMatchmakingRequest"`
		}
		err := gqlMutation(baseURL, u.token, `mutation { cancelMatchmakingRequest { request { id } } }`, nil, &resp)
		must(c, err, "cancel "+u.email)
	}
	runScanRound(c, bin, dbHost, dbPort, dbUser, dbPass, dbName, "round2")

	pairings = countInt(db, `SELECT count(*) FROM matchmaking_pairings`)
	c.check(pairings == 4, "round2 adds H-H2 -> 4 total pairings, got %d", pairings)
	gH, gH2 := gameOf("H"), gameOf("H2")
	c.check(gH > 0 && gH == gH2, "H and H2 share one game after re-submit (%d)", gH)
	c.check(gameOf("E") == -1 && gameOf("F") == -1, "E/F remain without games after cancellation")
	expectWS(c, H, 1, gH)
	expectWS(c, H2, 1, gH2)

	// 8. Round 3: concurrent HTTP submissions (6 users) then one scan.
	fmt.Println("== round-3: concurrent submissions")
	var wg sync.WaitGroup
	for i := 1; i <= 6; i++ {
		key := "J" + strconv.Itoa(i)
		u := users[key]
		ws, err := connectWS(baseURL, u.token)
		must(c, err, "ws for "+u.email)
		u.ws = ws
		wg.Add(1)
		go func(u *e2eUser, rank int) {
			defer wg.Done()
			_ = submit(u, rank, 10)
		}(u, 700+i) // ranks 701..706, spread <=5, delta 10 -> all mutually compatible
	}
	wg.Wait()
	time.Sleep(300 * time.Millisecond)
	runScanRound(c, bin, dbHost, dbPort, dbUser, dbPass, dbName, "round3")

	pairings = countInt(db, `SELECT count(*) FROM matchmaking_pairings`)
	c.check(pairings == 7, "round3 adds 3 J-pairs -> 7 total pairings, got %d", pairings)
	for i := 1; i <= 6; i++ {
		key := "J" + strconv.Itoa(i)
		gid := gameOf(key)
		c.check(gid > 0, key+" paired in round3 (game %d)", gid)
		expectWS(c, users[key], 1, gid)
	}

	// 9. Final invariants: empty queue, complete associations, all notifications sent once.
	fmt.Println("== final database invariants")
	queueCount := countInt(db, `SELECT count(*) FROM matchmake_requests`)
	c.check(queueCount == 0, "final queue has zero requests (no paired/cancelled residue), got %d", queueCount)

	playerEdges := countInt(db, `SELECT count(*) FROM game_user`)
	c.check(playerEdges == 2*7, "game_user has exactly 14 player edges (7 games x 2), got %d", playerEdges)

	danglingGames := countInt(db, `SELECT count(*) FROM games g WHERE NOT EXISTS (SELECT 1 FROM game_user gu WHERE gu.game_id=g.id)`)
	c.check(danglingGames == 0, "every game has player associations")

	sentNotifs := countInt(db, `SELECT count(*) FROM matchmake_notifications WHERE status='sent'`)
	totalNotifs := countInt(db, `SELECT count(*) FROM matchmake_notifications`)
	c.check(totalNotifs == 14 && sentNotifs == 14, "14 outbox notifications all sent (7 pairs x 2); total=%d sent=%d", totalNotifs, sentNotifs)

	// Each paired user has exactly one game_user edge across the e2e cast.
	multiGameUsers := countInt(db, `SELECT count(*) FROM (SELECT user_id FROM game_user GROUP BY user_id HAVING count(*) <> 1) t`)
	c.check(multiGameUsers == 0, "every registered paired user appears in exactly one game; users with !=1 edges: %d", multiGameUsers)

	// WS clients each saw exactly the expected number of data events.
	for _, u := range wsUsers {
		u.ws.mu.Lock()
		n := len(u.ws.got)
		u.ws.mu.Unlock()
		c.check(n == 1, "WS %s received exactly 1 match event over the subscription (got %d)", u.email, n)
	}
	for i := 1; i <= 6; i++ {
		u := users["J"+strconv.Itoa(i)]
		u.ws.mu.Lock()
		n := len(u.ws.got)
		u.ws.mu.Unlock()
		c.check(n == 1, "WS %s received exactly 1 match event (got %d)", u.email, n)
	}

	// Stop the server subprocess before reporting (os.Exit in report skips
	// deferred cleanup).
	_ = srv.Process.Kill()
	report(c)
}

func report(c *checker) {
	fmt.Println()
	if len(c.failures) == 0 {
		fmt.Println("E2E RESULT: ALL CHECKS PASSED")
		os.Exit(0)
	}
	fmt.Printf("E2E RESULT: %d CHECK(S) FAILED\n", len(c.failures))
	for _, f := range c.failures {
		fmt.Println(" -", f)
	}
	os.Exit(1)
}

func must(c *checker, err error, what string) {
	if err != nil {
		fmt.Printf("FATAL: %s: %v\n", what, err)
		if c != nil {
			report(c)
		}
		os.Exit(2)
	}
}

func childEnv(dbHost, dbPort, dbUser, dbPass, dbName, serverPort string) []string {
	key := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32))
	// Drop any pre-existing TENGEN_* variables so the overrides below are
	// the single source of truth for the child process.
	env := make([]string, 0, len(os.Environ()))
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "TENGEN_") {
			continue
		}
		env = append(env, kv)
	}
	overrides := map[string]string{
		"TENGEN_DB_HOST":                dbHost,
		"TENGEN_DB_PORT":                dbPort,
		"TENGEN_DB_USER":                dbUser,
		"TENGEN_DB_PASSWORD":            dbPass,
		"TENGEN_DB_DATABASE":            dbName,
		"TENGEN_HOST":                   "127.0.0.1",
		"TENGEN_PORT":                   serverPort,
		"TENGEN_JWT_SECRET_KEY":         key,
		"TENGEN_BCRYPT_COST":            "4",
		"TENGEN_MATCHMAKE_TICK_TIME_MS": "1000",
	}
	for k, v := range overrides {
		env = append(env, k+"="+v)
	}
	return env
}

func waitHTTP(url string, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	client := &http.Client{Timeout: 2 * time.Second}
	for time.Now().Before(deadline) {
		resp, err := client.Get(url)
		if err == nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			return true
		}
		time.Sleep(300 * time.Millisecond)
	}
	return false
}

func registerUser(baseURL, name, email string) (string, string, error) {
	body, _ := json.Marshal(map[string]string{"name": name, "email": email, "password": "hunter2"})
	resp, err := http.Post(baseURL+"/register", "application/json", bytes.NewReader(body))
	if err != nil {
		return "", "", err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		return "", "", fmt.Errorf("register %s status %d: %s", email, resp.StatusCode, string(raw))
	}
	var out struct {
		ID    string `json:"id"`
		Token string `json:"token"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return "", "", err
	}
	return out.Token, out.ID, nil
}

func gqlMutation(baseURL, token, query string, variables map[string]interface{}, out interface{}) error {
	payload := map[string]interface{}{"query": query}
	if variables != nil {
		payload["variables"] = variables
	}
	body, _ := json.Marshal(payload)
	req, err := http.NewRequest("POST", baseURL+"/graphql", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	client := &http.Client{Timeout: 15 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		return fmt.Errorf("graphql http %d: %s", resp.StatusCode, string(raw))
	}
	var envelope struct {
		Data   json.RawMessage          `json:"data"`
		Errors []map[string]interface{} `json:"errors"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return fmt.Errorf("decode response: %v: %s", err, string(raw))
	}
	if len(envelope.Errors) > 0 {
		return fmt.Errorf("graphql errors: %v", envelope.Errors)
	}
	if out != nil {
		return json.Unmarshal(envelope.Data, out)
	}
	return nil
}

func runScanRound(c *checker, bin, dbHost, dbPort, dbUser, dbPass, dbName, label string) {
	cmd := exec.Command(bin, "matchmake")
	cmd.Env = childEnv(dbHost, dbPort, dbUser, dbPass, dbName, envOr("E2E_SERVER_PORT", "18099"))
	cmd.Env = append(cmd.Env, "TENGEN_MATCHMAKE_ONCE=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		c.check(false, "scan round %s exited error: %v\n%s", label, err, string(out))
		return
	}
	fmt.Printf("  scan %s output tail: %s\n", label, strings.TrimSpace(lastLines(string(out), 3)))
}

func lastLines(s string, n int) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	if len(lines) <= n {
		return s
	}
	return strings.Join(lines[len(lines)-n:], "\n")
}

func countInt(db *sqlx.DB, query string, args ...interface{}) int {
	var n int
	if err := db.Get(&n, query, args...); err != nil {
		fmt.Println("DB query failed:", query, err)
		return -1
	}
	return n
}

func queueUserEmails(db *sqlx.DB) []string {
	var emails []string
	if err := db.Select(&emails, `
		SELECT i.email FROM matchmake_requests mr
		JOIN users u ON u.id = mr.user_id
		JOIN identities i ON i.id = u.identity_id
		ORDER BY mr.id`); err != nil {
		fmt.Println("queue query failed:", err)
	}
	return emails
}

func containsAll(haystack []string, needles ...string) bool {
	for _, n := range needles {
		found := false
		for _, h := range haystack {
			if h == n {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func containsAny(haystack []string, needles ...string) bool {
	for _, n := range needles {
		for _, h := range haystack {
			if strings.Contains(h, n) {
				return true
			}
		}
	}
	return false
}

// --- minimal graphql-ws (legacy) client ------------------------------------

type wsClient struct {
	conn *websocket.Conn
	mu   sync.Mutex
	got  []string
}

func connectWS(baseURL, token string) (*wsClient, error) {
	wsURL := strings.Replace(baseURL, "http://", "ws://", 1) + "/graphql"
	dialer := websocket.Dialer{Subprotocols: []string{"graphql-ws"}, HandshakeTimeout: 10 * time.Second}
	header := http.Header{}
	header.Set("Authorization", "Bearer "+token)
	conn, resp, err := dialer.Dial(wsURL, header)
	if err != nil {
		if resp != nil {
			body, _ := io.ReadAll(resp.Body)
			return nil, fmt.Errorf("ws dial: %v (status %d): %s", err, resp.StatusCode, string(body))
		}
		return nil, fmt.Errorf("ws dial: %v", err)
	}
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if err := conn.WriteJSON(map[string]string{"type": "connection_init"}); err != nil {
		conn.Close()
		return nil, err
	}
	var ack map[string]interface{}
	if err := conn.ReadJSON(&ack); err != nil {
		conn.Close()
		return nil, fmt.Errorf("connection_ack: %v", err)
	}
	if ack["type"] != "connection_ack" {
		conn.Close()
		return nil, fmt.Errorf("expected connection_ack, got %+v", ack)
	}
	conn.SetReadDeadline(time.Time{})
	start := map[string]interface{}{
		"id":   "1",
		"type": "start",
		"payload": map[string]interface{}{
			"query": subQuery,
		},
	}
	if err := conn.WriteJSON(start); err != nil {
		conn.Close()
		return nil, err
	}
	cl := &wsClient{conn: conn}
	go cl.readLoop()
	return cl, nil
}

func (c *wsClient) readLoop() {
	defer c.conn.Close()
	for {
		var msg struct {
			Type    string          `json:"type"`
			Payload json.RawMessage `json:"payload"`
		}
		if err := c.conn.ReadJSON(&msg); err != nil {
			return
		}
		if msg.Type != "data" {
			continue
		}
		var p struct {
			Data struct {
				Completions *struct {
					Game struct {
						ID string `json:"id"`
					} `json:"game"`
				} `json:"matchmakingRequestCompletions"`
			} `json:"data"`
		}
		if err := json.Unmarshal(msg.Payload, &p); err != nil {
			continue
		}
		if p.Data.Completions != nil {
			gid := p.Data.Completions.Game.ID
			c.mu.Lock()
			c.got = append(c.got, gid)
			c.mu.Unlock()
		}
	}
}

// expectWS waits up to 10s for want events and asserts the count and, when
// expectedGame > 0, that the event carries that game id.
func expectWS(c *checker, u *e2eUser, want int, expectedGame int64) {
	if u.ws == nil {
		c.check(false, "WS client missing for %s", u.email)
		return
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		u.ws.mu.Lock()
		n := len(u.ws.got)
		u.ws.mu.Unlock()
		if n >= want {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	u.ws.mu.Lock()
	got := append([]string(nil), u.ws.got...)
	u.ws.mu.Unlock()
	c.check(len(got) == want, "WS %s received %d event(s), want %d (got %v)", u.email, len(got), want, got)
	if want == 1 && expectedGame > 0 {
		c.check(got[0] == strconv.FormatInt(expectedGame, 10),
			"WS %s notification game %s matches DB game %d", u.email, got[0], expectedGame)
	}
}

func max0(n int) int {
	if n < 0 {
		return 0
	}
	return n
}
