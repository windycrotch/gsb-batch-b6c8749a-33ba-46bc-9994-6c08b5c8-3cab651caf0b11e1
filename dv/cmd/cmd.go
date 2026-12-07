package cmd

import (
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/named-data/ndnd/dv/config"
	"github.com/named-data/ndnd/std/utils"
	"github.com/named-data/ndnd/std/utils/toolutils"
	"github.com/spf13/cobra"
)

var CmdDv = &cobra.Command{
	Use:     "ndn-dv CONFIG-FILE",
	Short:   "NDN Distance Vector Routing Daemon",
	GroupID: "run",
	Version: utils.NDNdVersion,
	Args:    cobra.ExactArgs(1),
	Run:     run,
}

// (AI GENERATED DESCRIPTION): Initializes a DvExecutor from a YAML configuration file and runs it until an interrupt (Ctrl‑C or SIGTERM) is received or the router exits on its own, at which point it stops the executor and exits with a status reflecting whether the router failed.
func run(cmd *cobra.Command, args []string) {
	os.Exit(runDv(args[0]))
}

// runDv runs the standalone NDN distance vector router and returns the
// process exit code. The router runs in a goroutine so that its own
// termination (normal or otherwise) can be distinguished from a signal.
func runDv(configFile string) int {
	config := struct {
		Config *config.Config `json:"dv"`
	}{
		Config: config.DefaultConfig(),
	}
	toolutils.ReadYaml(&config, configFile)

	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sigchan)

	dve, err := NewDvExecutor(config.Config)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Unable to initialize router: %+v\n", err)
		return 1
	}

	done := make(chan error, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				done <- fmt.Errorf("router panicked: %v", r)
			}
		}()
		done <- dve.Start()
	}()

	// Wait for an interrupt or for the router to end on its own.
	select {
	case <-sigchan:
		// Stop the router and wait for its cleanup to finish before exiting.
		dve.Stop()
		if err := <-done; err != nil {
			fmt.Fprintf(os.Stderr, "Router stopped: %v\n", err)
		}
		return 0
	case err := <-done:
		fmt.Fprintf(os.Stderr, "Router exited: %v\n", err)
		return 1
	}
}
