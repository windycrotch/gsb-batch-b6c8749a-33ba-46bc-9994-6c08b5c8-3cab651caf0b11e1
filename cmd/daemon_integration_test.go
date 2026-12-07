//go:build linux

package cmd_test

import (
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

const (
	// procWaitTimeout bounds how long a test waits for the daemon to exit.
	procWaitTimeout = 30 * time.Second
	// logWaitTimeout bounds how long a test waits for a log line.
	logWaitTimeout = 20 * time.Second
)

// buildDaemonBinary builds the real ndnd binary used by the tests. The
// acceptance criteria are about actual process behavior, so no in-process
// substitute is used.
func buildDaemonBinary(t *testing.T) string {
	t.Helper()

	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("go toolchain not available")
	}

	bin := filepath.Join(t.TempDir(), "ndnd")
	cmd := exec.Command("go", "build", "-o", bin, "github.com/named-data/ndnd/cmd/ndnd")
	cmd.Env = os.Environ()
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Skipf("unable to build ndnd binary in this environment: %v\n%s", err, out)
	}
	return bin
}

// writeConfig writes a combined daemon config with only the Unix socket
// face enabled, so tests do not contend for well-known ports.
func writeConfig(t *testing.T, dir string, sock string) string {
	t.Helper()

	conf := filepath.Join(dir, "conf.yml")
	content := fmt.Sprintf(`dv:
  network: /test
  router: /test/node1
  keychain: "insecure"
fw:
  faces:
    unix:
      enabled: true
      socket_path: %s
    tcp:
      enabled: false
    udp:
      enabled_unicast: false
      enabled_multicast: false
    websocket:
      enabled: false
  fw:
    threads: 1
`, sock)

	if err := os.WriteFile(conf, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return conf
}

// startDaemon starts `ndnd daemon` with its (and its children's) output
// redirected to a log file, and registers cleanup.
func startDaemon(t *testing.T, bin string, conf string, dir string, extraEnv ...string) (*exec.Cmd, string) {
	t.Helper()

	logPath := filepath.Join(dir, "daemon.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command(bin, "daemon", conf)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.Env = append(os.Environ(), extraEnv...)
	if err := cmd.Start(); err != nil {
		logFile.Close()
		t.Fatal(err)
	}

	t.Cleanup(func() {
		killMatching(dir, " run ")
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
		}
		logFile.Close()
	})
	return cmd, logPath
}

// waitForLog waits until substr appears in path.
func waitForLog(t *testing.T, path string, substr string) {
	t.Helper()

	deadline := time.Now().Add(logWaitTimeout)
	for time.Now().Before(deadline) {
		if data, err := os.ReadFile(path); err == nil && strings.Contains(string(data), substr) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	data, _ := os.ReadFile(path)
	t.Fatalf("timed out waiting for %q in log\nlog contents:\n%s", substr, data)
}

// readLog returns the log contents.
func readLog(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// waitExit waits for cmd to exit and returns its exit code.
func waitExit(t *testing.T, cmd *exec.Cmd) int {
	t.Helper()

	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()

	select {
	case err := <-done:
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			return exitErr.ExitCode()
		}
		if err != nil {
			t.Fatalf("wait: %v", err)
		}
		return 0
	case <-time.After(procWaitTimeout):
		t.Fatalf("daemon did not exit within %s", procWaitTimeout)
		return -1
	}
}

// findProcs lists pids whose command line contains both dir and needle.
func findProcs(dir string, needle string) []int {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil
	}

	var pids []int
	for _, entry := range entries {
		pid := 0
		if _, err := fmt.Sscanf(entry.Name(), "%d", &pid); err != nil || pid == 0 {
			continue
		}
		raw, err := os.ReadFile(filepath.Join("/proc", entry.Name(), "cmdline"))
		if err != nil {
			continue
		}
		cmdline := strings.ReplaceAll(string(raw), "\x00", " ")
		if strings.Contains(cmdline, dir) && strings.Contains(cmdline, needle) {
			pids = append(pids, pid)
		}
	}
	return pids
}

// killMatching kills leftover processes belonging to this test's directory.
func killMatching(dir string, needle string) {
	for _, pid := range findProcs(dir, needle) {
		_ = syscall.Kill(pid, syscall.SIGKILL)
	}
}

// requireNoChildren asserts no daemon child for dir survives.
func requireNoChildren(t *testing.T, dir string) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(findProcs(dir, " run ")) == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("daemon child processes survived: %v", findProcs(dir, " run "))
}

// TestDaemonStartupOrderingAndSignalShutdown verifies that one SIGINT, sent
// after the router has started, stops the router before the forwarder and
// exits with status zero, leaving no processes behind.
func TestDaemonStartupOrderingAndSignalShutdown(t *testing.T) {
	bin := buildDaemonBinary(t)
	dir := t.TempDir()
	sock := filepath.Join(dir, "nfd.sock")
	conf := writeConfig(t, dir, sock)

	cmd, logPath := startDaemon(t, bin, conf, dir)

	waitForLog(t, logPath, "Starting DV router")

	// The router has appeared: the forwarder socket must already accept
	// connections, i.e. the router started only after the forwarder was ready.
	conn, err := net.DialTimeout("unix", sock, time.Second)
	if err != nil {
		t.Fatalf("router started before forwarder socket was connectable: %v", err)
	}
	conn.Close()

	if len(findProcs(dir, "dv run")) == 0 {
		t.Fatal("router process not found after it announced startup")
	}
	if len(findProcs(dir, "fw run")) == 0 {
		t.Fatal("forwarder process not found")
	}

	if err := cmd.Process.Signal(syscall.SIGINT); err != nil {
		t.Fatal(err)
	}

	if code := waitExit(t, cmd); code != 0 {
		t.Fatalf("daemon exit code = %d, want 0", code)
	}

	requireNoChildren(t, dir)

	log := readLog(t, logPath)
	for _, want := range []string{"Forwarder ready - starting router", "Received signal - stopping", "Stopped DV router", "Stopped NDN forwarder"} {
		if !strings.Contains(log, want) {
			t.Fatalf("log missing %q:\n%s", want, log)
		}
	}

	// Router must stop before the forwarder.
	dvStop := strings.Index(log, "Stopped DV router")
	fwStop := strings.Index(log, "Stopped NDN forwarder")
	if dvStop > fwStop {
		t.Fatalf("forwarder stopped before router:\n%s", log)
	}
}

// TestDaemonReadinessTimeout verifies that when the forwarder never exposes a
// connectable socket, the router is never started, the already-started
// forwarder is not left behind, and the daemon exits non-zero.
func TestDaemonReadinessTimeout(t *testing.T) {
	bin := buildDaemonBinary(t)
	dir := t.TempDir()
	sock := filepath.Join(dir, "nfd.sock")
	conf := writeConfig(t, dir, sock)

	// A one-millisecond readiness window is shorter than process startup, so
	// the daemon must give up before the router can be started.
	cmd, logPath := startDaemon(t, bin, conf, dir, "NDND_DAEMON_READY_TIMEOUT=1ms")

	if code := waitExit(t, cmd); code == 0 {
		t.Fatalf("daemon exit code = 0, want non-zero")
	}

	requireNoChildren(t, dir)

	log := readLog(t, logPath)
	if strings.Contains(log, "Starting DV router") {
		t.Fatalf("router started despite readiness timeout:\n%s", log)
	}
	if !strings.Contains(log, "Forwarder did not become ready") {
		t.Fatalf("missing readiness failure log:\n%s", log)
	}
}

// TestDaemonRouterAbnormalExit verifies that the router exiting on its own
// triggers the same orderly shutdown (router, then forwarder), with a
// non-zero daemon exit status.
func TestDaemonRouterAbnormalExit(t *testing.T) {
	bin := buildDaemonBinary(t)
	dir := t.TempDir()
	sock := filepath.Join(dir, "nfd.sock")
	conf := writeConfig(t, dir, sock)

	cmd, logPath := startDaemon(t, bin, conf, dir)

	waitForLog(t, logPath, "Starting DV router")

	// Kill the router process, simulating an abnormal router exit.
	var dvPids []int
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if dvPids = findProcs(dir, "dv run"); len(dvPids) > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if len(dvPids) == 0 {
		t.Fatal("router process not found")
	}
	if err := syscall.Kill(dvPids[0], syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}

	if code := waitExit(t, cmd); code == 0 {
		t.Fatalf("daemon exit code = 0 after abnormal router exit, want non-zero")
	}

	requireNoChildren(t, dir)

	log := readLog(t, logPath)
	if !strings.Contains(log, "Router exited unexpectedly") {
		t.Fatalf("missing abnormal router exit log:\n%s", log)
	}
	if !strings.Contains(log, "Stopped NDN forwarder") {
		t.Fatalf("forwarder was not stopped after router exit:\n%s", log)
	}
}

// TestDaemonRepeatedSignals verifies that repeated signals during shutdown do
// not cause repeated stops or a premature exit.
func TestDaemonRepeatedSignals(t *testing.T) {
	bin := buildDaemonBinary(t)
	dir := t.TempDir()
	sock := filepath.Join(dir, "nfd.sock")
	conf := writeConfig(t, dir, sock)

	cmd, logPath := startDaemon(t, bin, conf, dir)
	waitForLog(t, logPath, "Starting DV router")

	for i := 0; i < 3; i++ {
		if err := cmd.Process.Signal(syscall.SIGINT); err != nil {
			t.Fatal(err)
		}
	}

	if code := waitExit(t, cmd); code != 0 {
		t.Fatalf("daemon exit code = %d after repeated signals, want 0", code)
	}

	requireNoChildren(t, dir)

	log := readLog(t, logPath)
	if got := strings.Count(log, "Received signal - stopping"); got != 1 {
		t.Fatalf("handled %d signals, want exactly 1:\n%s", got, log)
	}
}
