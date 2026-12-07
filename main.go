package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/esrrhs/gohome/common"
	"github.com/esrrhs/gohome/loggo"
)

var (
	version   = "0.3"
	buildDate = "unknown"
)

func main() {
	defer common.CrashLog()

	listen := flag.String("l", "", "listen addr and port, e.g. :1080 or 127.0.0.1:1080")
	nolog := flag.Int("nolog", 0, "write log file (1 to disable log files)")
	noprint := flag.Int("noprint", 0, "print logs to stdout (1 to disable)")
	loglevel := flag.String("loglevel", "info", "log level: debug, info, warn, error")
	user := flag.String("u", "", "SOCKS5 username (empty for no authentication)")
	password := flag.String("p", "", "SOCKS5 password")
	drainTimeout := flag.Duration("drain-timeout", DefaultDrainTimeout,
		"maximum time to wait for active forwarding connections to finish after SIGINT/SIGTERM before force-closing the remainder (e.g. 5s, 1m; 0 falls back to the default)")
	showVersion := flag.Bool("v", false, "show version and build date")

	flag.Parse()

	if *showVersion {
		fmt.Printf("socksserver %s (built %s)\n", version, buildDate)
		return
	}

	if *listen == "" {
		flag.Usage()
		return
	}

	level := loggo.LEVEL_INFO
	if loggo.NameToLevel(*loglevel) >= 0 {
		level = loggo.NameToLevel(*loglevel)
	}
	loggo.Ini(loggo.Config{
		Level:     level,
		Prefix:    "socksserver",
		MaxDay:    3,
		NoLogFile: *nolog > 0,
		NoPrint:   *noprint > 0,
	})
	loggo.Info("socksserver %s starting...", version)

	server, err := NewServer(*listen, *user, *password, *drainTimeout)
	if err != nil {
		loggo.Error("server start fail: %s", err)
		return
	}

	// Graceful, observable drain on SIGINT / SIGTERM. The signal handler only
	// triggers the state machine; Shutdown stops accepting immediately, waits
	// for existing sessions up to -drain-timeout, force-closes the rest and
	// emits the final summary before returning (process exits 0).
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	go func() {
		sig := <-sigChan
		loggo.Info("received signal %s, beginning graceful shutdown (drain ceiling %s)", sig, *drainTimeout)
		server.Shutdown()
	}()

	if err := server.Serve(); err != nil {
		loggo.Error("server accept loop exited with error: %s", err)
	}

	// Make sure the drain/summary has fully completed before the process exits.
	<-server.ShutdownDone()
	loggo.Info("socksserver stopped, exit 0")
}
