package cmd

import (
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	yaml "github.com/goccy/go-yaml"
	dv_config "github.com/named-data/ndnd/dv/config"
	fw_core "github.com/named-data/ndnd/fw/core"
	stlog "github.com/named-data/ndnd/std/log"
	"github.com/named-data/ndnd/std/utils"
	"github.com/named-data/ndnd/std/utils/toolutils"
	"github.com/spf13/cobra"
)

const (
	// defaultForwarderReadyTimeout is how long the combined daemon waits for
	// the forwarder's Unix socket to accept connections before giving up.
	defaultForwarderReadyTimeout = 10 * time.Second
	// forwarderReadyPollInterval is the delay between connection attempts.
	forwarderReadyPollInterval = 50 * time.Millisecond
	// forwarderReadyDialTimeout bounds a single readiness probe.
	forwarderReadyDialTimeout = 250 * time.Millisecond
	// childStopTimeout bounds how long a child may take to exit after being
	// asked to stop before it is forcibly killed.
	childStopTimeout = 15 * time.Second
)

// readyTimeoutEnv optionally overrides the forwarder readiness timeout. It
// accepts a Go duration string (e.g. "2s") or a plain number of seconds.
const readyTimeoutEnv = "NDND_DAEMON_READY_TIMEOUT"

// errInterrupted is returned when a termination signal arrives while the
// daemon is still waiting for the forwarder to become ready.
var errInterrupted = errors.New("startup interrupted by signal")

// daemonTag is the log tag for the combined daemon.
type daemonTag struct{}

// String returns the log tag string for the combined daemon.
func (daemonTag) String() string {
	return "ndnd-daemon"
}

var daemonLog = daemonTag{}

var cmdDaemon = &cobra.Command{
	Use:     "daemon CONFIG-FILE",
	Short:   "NDN Combined Daemon",
	Long:    "NDN Forwarder-Router combined daemon",
	Example: `  https://github.com/named-data/ndnd/blob/main/docs/daemon-example.md`,
	GroupID: "daemons",
	Version: utils.NDNdVersion,
	Args:    cobra.ExactArgs(1),
	Run:     daemon,
}

// daemon runs the combined forwarder-router daemon.
func daemon(_ *cobra.Command, args []string) {
	os.Exit(runDaemon(args[0]))
}

// runDaemon runs the combined forwarder-router daemon and returns the
// process exit code.
//
// The forwarder and the router each run as a separate child process spawned
// from the same binary, so the daemon can observe and control both lifetimes.
// The forwarder is started first; the router is only started once the
// forwarder's Unix socket accepts connections. On shutdown the router is
// stopped and awaited before the forwarder is stopped and awaited.
func runDaemon(configFile string) int {
	config := struct {
		Fw *fw_core.Config   `json:"fw"`
		Dv *dv_config.Config `json:"dv"`
	}{
		Fw: fw_core.DefaultConfig(),
		Dv: dv_config.DefaultConfig(),
	}
	toolutils.ReadYaml(&config, configFile)

	configDir, err := filepath.Abs(filepath.Dir(configFile))
	if err != nil {
		stlog.Error(daemonLog, "Unable to resolve configuration directory", "err", err)
		return 1
	}
	config.Fw.Core.BaseDir = configDir

	// The combined daemon requires a Unix socket between router and
	// forwarder.
	if !config.Fw.Faces.Unix.Enabled {
		stlog.Error(daemonLog, "Unix socket must be enabled for the combined daemon")
		return 2
	}

	// Point the router at the exact socket the forwarder listens on.
	sock := os.ExpandEnv(config.Fw.Faces.Unix.SocketPath)
	if runtime.GOOS != "windows" { // wrong slashes for a unix URI
		sock = config.Fw.ResolveRelPath(sock)
	} else if !filepath.IsAbs(sock) {
		// The forwarder resolves a relative path against its working
		// directory; pin it to the config directory so the readiness probe
		// and the router agree regardless of where the daemon was started.
		sock = filepath.Join(configDir, sock)
	}
	// Write the resolved path back so the forwarder child listens on exactly
	// this socket, even when a relative or env-expanded path was configured.
	config.Fw.Faces.Unix.SocketPath = sock

	exe, err := os.Executable()
	if err != nil {
		stlog.Error(daemonLog, "Unable to locate own executable", "err", err)
		return 1
	}

	// The combined configuration format is unchanged. Each child receives
	// the corresponding section in the format understood by its standalone
	// command (fw run / dv run). The files are written next to the combined
	// config so that relative paths resolve to the same locations.
	fwConfigFile, err := writeChildConfig(configDir, ".ndnd-daemon-fw-*.yml", config.Fw)
	if err != nil {
		stlog.Error(daemonLog, "Unable to write forwarder configuration", "err", err)
		return 1
	}
	defer os.Remove(fwConfigFile)

	dvConfigFile, err := writeChildConfig(configDir, ".ndnd-daemon-dv-*.yml",
		struct {
			Dv *dv_config.Config `json:"dv"`
		}{Dv: config.Dv})
	if err != nil {
		stlog.Error(daemonLog, "Unable to write router configuration", "err", err)
		return 1
	}
	defer os.Remove(dvConfigFile)

	// Signals are captured for the daemon's whole lifetime. After the first
	// signal, further signals are intentionally ignored instead of falling
	// back to the default terminate action, so repeated signals cannot
	// trigger another stop or an early exit.
	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sigchan)

	// Start the forwarder first.
	fw, err := startChild(exe, []string{"fw", "run", fwConfigFile}, nil)
	if err != nil {
		stlog.Error(daemonLog, "Unable to start forwarder", "err", err)
		return 1
	}

	// Wait until the forwarder's Unix socket is actually connectable instead
	// of relying on a fixed sleep.
	if err := waitForForwarder(sock, sigchan, fw); err != nil {
		if errors.Is(err, errInterrupted) {
			stlog.Info(daemonLog, "Received signal during startup - exit")
		} else {
			stlog.Error(daemonLog, "Forwarder did not become ready - aborting", "err", err)
		}

		// Never leave the already started forwarder running.
		fw.stopAndWait()

		if errors.Is(err, errInterrupted) {
			return 0
		}
		return 1
	}
	stlog.Info(daemonLog, "Forwarder ready - starting router", "socket", sock)

	// Start the router, pointed at the forwarder's socket.
	dv, err := startChild(exe, []string{"dv", "run", dvConfigFile},
		[]string{"NDN_CLIENT_TRANSPORT=" + transportURI(sock)})
	if err != nil {
		stlog.Error(daemonLog, "Unable to start router - stopping", "err", err)
		fw.stopAndWait()
		return 1
	}

	// Wait for a termination signal or for either child to exit. A child
	// that exits on its own is a failure and triggers the same orderly
	// shutdown instead of leaving the other subsystem running.
	abnormal := false
	select {
	case sig := <-sigchan:
		stlog.Info(daemonLog, "Received signal - stopping", "signal", sig)
	case <-dv.exited:
		// A signal may have arrived at about the same time; in that case
		// this is a normal stop rather than an unexpected router exit.
		if sig, ok := drainSignal(sigchan); ok {
			stlog.Info(daemonLog, "Received signal - stopping", "signal", sig)
		} else {
			stlog.Error(daemonLog, "Router exited unexpectedly - stopping",
				"err", dv.wait())
			abnormal = true
		}
	case <-fw.exited:
		if sig, ok := drainSignal(sigchan); ok {
			stlog.Info(daemonLog, "Received signal - stopping", "signal", sig)
		} else {
			stlog.Error(daemonLog, "Forwarder exited unexpectedly - stopping",
				"err", fw.wait())
			abnormal = true
		}
	}

	// Stop the router first and wait for it to end. Additional signals
	// received while shutting down are ignored on purpose, so they cannot
	// trigger another stop or an early exit.
	dv.stopAndWait()

	// Then stop the forwarder and wait for it to end.
	fw.stopAndWait()

	stlog.Info(daemonLog, "Stopped")
	if abnormal {
		return 1
	}
	return 0
}

// waitForForwarder polls the forwarder's Unix socket until it accepts a
// connection, the timeout expires, a signal arrives, or the forwarder exits.
func waitForForwarder(sock string, sigchan <-chan os.Signal, fw *childProc) error {
	deadline := time.Now().Add(readyTimeout())
	lastErr := fmt.Errorf("unix socket %q is not connectable", sock)

	for {
		conn, err := net.DialTimeout("unix", sock, forwarderReadyDialTimeout)
		if err == nil {
			conn.Close()
			return nil
		}
		lastErr = err

		select {
		case <-sigchan:
			return errInterrupted
		case <-fw.exited:
			return fmt.Errorf("forwarder exited before its socket became ready: %w", fw.wait())
		case <-time.After(forwarderReadyPollInterval):
		}

		if time.Now().After(deadline) {
			return fmt.Errorf("unix socket %q not ready within %s: %w",
				sock, readyTimeout(), lastErr)
		}
	}
}

// readyTimeout returns the forwarder readiness timeout, honoring the
// NDND_DAEMON_READY_TIMEOUT override when present.
func readyTimeout() time.Duration {
	raw := strings.TrimSpace(os.Getenv(readyTimeoutEnv))
	if raw == "" {
		return defaultForwarderReadyTimeout
	}

	if d, err := time.ParseDuration(raw); err == nil && d > 0 {
		return d
	}
	if secs, err := strconv.ParseFloat(raw, 64); err == nil && secs > 0 {
		return time.Duration(secs * float64(time.Second))
	}
	return defaultForwarderReadyTimeout
}

// transportURI returns the NDN client transport URI for a Unix socket path.
// Windows paths cannot appear in the authority part of a URI, so the opaque
// form (unix:C:\path) is used there.
func transportURI(sock string) string {
	if runtime.GOOS == "windows" {
		return "unix:" + sock
	}
	return "unix://" + sock
}

// writeChildConfig marshals value into a temporary YAML config file located
// next to the combined config, so relative paths resolve identically. If
// that directory is not writable, the system temporary directory is used.
func writeChildConfig(dir string, pattern string, value any) (string, error) {
	data, err := yaml.Marshal(value)
	if err != nil {
		return "", err
	}

	f, err := os.CreateTemp(dir, pattern)
	if err != nil {
		f, err = os.CreateTemp("", pattern)
		if err != nil {
			return "", err
		}
		stlog.Warn(daemonLog, "Configuration directory not writable - using temporary directory",
			"dir", dir, "tmp", filepath.Dir(f.Name()))
	}
	defer f.Close()

	if _, err := f.Write(data); err != nil {
		os.Remove(f.Name())
		return "", err
	}
	return f.Name(), nil
}

// childProc is a running child process with its exit status.
type childProc struct {
	cmd    *exec.Cmd
	once   sync.Once
	exited chan struct{}
	err    error
}

// startChild starts a child process and begins waiting for it in the
// background. extraEnv entries override variables of the same name in the
// parent environment.
func startChild(exe string, args []string, extraEnv []string) (*childProc, error) {
	cmd := exec.Command(exe, args...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.Env = append(withoutEnv(os.Environ(), extraEnv), extraEnv...)
	// Keep children out of the daemon's process group, so that terminal
	// signals reach only the daemon; the daemon then stops each child in a
	// well-defined order.
	configureChildProcess(cmd)

	if err := cmd.Start(); err != nil {
		return nil, err
	}

	c := &childProc{
		cmd:    cmd,
		exited: make(chan struct{}),
	}
	go c.wait()
	return c, nil
}

// wait waits for the process to exit and returns its error, if any. Safe to
// call multiple times.
func (c *childProc) wait() error {
	c.once.Do(func() {
		c.err = c.cmd.Wait()
		close(c.exited)
	})
	return c.err
}

// stopAndWait asks the process to terminate gracefully and waits for it to
// exit, killing it if it does not stop in time. It is a no-op if the process
// has already exited.
func (c *childProc) stopAndWait() {
	select {
	case <-c.exited:
		return
	default:
	}

	if err := signalStop(c.cmd.Process); err != nil {
		stlog.Warn(daemonLog, "Unable to signal child", "pid", c.cmd.Process.Pid, "err", err)
	}

	select {
	case <-c.exited:
	case <-time.After(childStopTimeout):
		stlog.Error(daemonLog, "Child did not stop in time - killing", "pid", c.cmd.Process.Pid)
		_ = c.cmd.Process.Kill()
		<-c.exited
	}
}

// withoutEnv removes entries whose variable name matches any variable name
// present in extraEnv, so append(withoutEnv(...), extraEnv...) unambiguously
// sets the desired values.
func withoutEnv(environ []string, extraEnv []string) []string {
	if len(extraEnv) == 0 {
		return environ
	}

	names := make(map[string]struct{}, len(extraEnv))
	for _, entry := range extraEnv {
		name, _, _ := strings.Cut(entry, "=")
		names[name] = struct{}{}
	}

	out := make([]string, 0, len(environ)+len(extraEnv))
	for _, entry := range environ {
		name, _, _ := strings.Cut(entry, "=")
		if _, ok := names[name]; ok {
			continue
		}
		out = append(out, entry)
	}
	return out
}

// drainSignal returns a pending signal from the channel, if any.
func drainSignal(sigchan <-chan os.Signal) (os.Signal, bool) {
	select {
	case sig := <-sigchan:
		return sig, true
	default:
		return nil, false
	}
}
