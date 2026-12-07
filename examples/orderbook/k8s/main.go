// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

// Command k8s runs one pod of the orderbook on Kubernetes, with Leases as its membership and
// store.
//
//	kubectl apply -k examples/orderbook/k8s/deploy
//
// The pod is built to run in a cluster: the manifests in orderbook/k8s/deploy start three
// replicas of it next to one journalsvc that holds the journal and its fences, so nothing
// outside the cluster is touched. Build the images from the repository root, load them into a
// kind cluster and apply the manifests:
//
//	docker build -f examples/signer/k8s/Dockerfile --build-arg PKG=./orderbook/k8s -t tenure-orderbook:dev .
//	docker build -f examples/signer/k8s/Dockerfile --build-arg PKG=./orderbook/journalsvc -t tenure-journalsvc:dev .
//	kind create cluster --name tenure-examples
//	kind load docker-image tenure-orderbook:dev tenure-journalsvc:dev --name tenure-examples
//	kubectl apply -k examples/orderbook/k8s/deploy
//	kubectl -n tenure-orderbook rollout status deploy/journalsvc deploy/orderbook --timeout 120s
//
// The program takes no flags. It reads POD_NAME (the member ID), POD_IP (the address it tells the
// group, POD_IP:8080; it serves on port 8080 of every address), SLOTS (the slot count, 3 in the
// manifests, one per replica, so that a rolling deploy moves each shard once) and JOURNAL_URL
// (the journal service), and the namespace from the service account's files. It builds its
// client with k8s.RESTConfig over the in-cluster configuration and joins the group "orderbook"
// in that namespace.
//
// The markets space has 16 shards and is fenced; POST /orders takes one order and answers as the
// orderbook command's pods do: a pod that does not own the market's shard answers 421 with the
// owner's address in Tenure-Route, so a client that follows it, or a Router, reaches the owner.
// GET /healthz answers 200 once the node has started, which is the pods' readiness. GET
// /tenure/view relays the node's views with viewhttp.Handler, so that routers can follow the group
// through the orderbook's Service instead of watching the Leases each; it is for clients inside
// the cluster only, as is the whole Service. On SIGTERM
// the program drains the node for up to 25 s and closes it for up to 3 s, so that its shards
// move to the other pods before the pod ends, keeps answering for up to 2 s more, closing each
// connection after its answer rather than under a client that is sending on it, and exits 0. The program has no mode that runs
// outside a cluster: its unit tests start it against a fake Kubernetes API, and the test of the
// whole deployment runs on kind.
package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/examples/internal/orderbook"
	"github.com/hmdsefi/tenure/k8s"
	"github.com/hmdsefi/tenure/routehttp"
	"github.com/hmdsefi/tenure/viewhttp"
)

const (
	// namespaceFile is where Kubernetes mounts the pod's namespace.
	namespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

	// group is the name of the tenure group, and so the prefix of the Leases.
	group = "orderbook"

	// port is the port the pod serves on.
	port = "8080"

	// startTimeout bounds tenure.Start.
	startTimeout = 30 * time.Second

	// drainTimeout and closeTimeout bound the stop on SIGTERM; with the shutdown of the HTTP
	// server they fit in the pod's 30 s of termination grace.
	drainTimeout = 25 * time.Second
	closeTimeout = 3 * time.Second

	// shutdownTimeout bounds the wait for requests in flight after the node is closed. With the
	// drain and the close it makes 29 s, inside the pod's 30 s of termination grace.
	shutdownTimeout = time.Second

	// lingerTimeout is how long the pod keeps answering once its node is closed, before the
	// shutdown of the HTTP server closes the connections left idle. It comes out of the time the
	// drain and the close did not use, so the stop still fits in drainTimeout, closeTimeout and
	// shutdownTimeout.
	lingerTimeout = 2 * time.Second

	// httpTimeout bounds one call to the journal service.
	httpTimeout = 5 * time.Second

	// viewPath is where the pod relays its views to routers.
	viewPath = "/tenure/view"
)

func main() {
	os.Exit(exitCode())
}

// exitCode runs the program until SIGINT or SIGTERM and returns its exit code.
func exitCode() int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Getenv, os.ReadFile); err != nil {
		fmt.Fprintln(os.Stderr, "orderbook:", err)
		return 1
	}
	return 0
}

// config is what the pod reads from its environment.
type config struct {
	podName   string
	podIP     string
	slots     int
	journal   string
	namespace string
}

// addr is the address the pod serves on and tells the group.
func (c config) addr() string { return net.JoinHostPort(c.podIP, port) }

// parseEnv reads the configuration from env and the namespace file's content. It returns an
// error that names the first variable that is missing or wrong.
func parseEnv(env func(string) string, namespace string) (config, error) {
	c := config{
		podName:   env("POD_NAME"),
		podIP:     env("POD_IP"),
		journal:   env("JOURNAL_URL"),
		namespace: strings.TrimSpace(namespace),
	}
	for _, v := range []struct{ name, val string }{
		{"POD_NAME", c.podName}, {"POD_IP", c.podIP}, {"JOURNAL_URL", c.journal},
		{"the namespace", c.namespace},
	} {
		if v.val == "" {
			return config{}, fmt.Errorf("%s is not set", v.name)
		}
	}
	if net.ParseIP(c.podIP) == nil {
		return config{}, fmt.Errorf("POD_IP %q is not an IP address", c.podIP)
	}
	if s := env("SLOTS"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 0 {
			return config{}, fmt.Errorf("SLOTS %q is not a count", s)
		}
		c.slots = n
	}
	return c, nil
}

// run reads the configuration, builds the in-cluster client and serves until ctx ends.
func run(ctx context.Context, env func(string) string, readFile func(string) ([]byte, error)) error {
	ns, err := readFile(namespaceFile)
	if err != nil {
		return fmt.Errorf("read the namespace: %w", err)
	}
	cfg, err := parseEnv(env, string(ns))
	if err != nil {
		return err
	}
	rc, err := k8s.RESTConfig(rest.InClusterConfig())
	if err != nil {
		return fmt.Errorf("in-cluster configuration: %w", err)
	}
	client, err := kubernetes.NewForConfig(rc)
	if err != nil {
		return fmt.Errorf("client: %w", err)
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", ":"+port)
	if err != nil {
		return err
	}
	return serve(ctx, cfg, client, ln)
}

// serve starts the node on client and serves on ln until ctx ends, then drains and closes the
// node. Until Start returns, every path answers 503, /healthz too, which keeps the pod out of
// the Service.
func serve(ctx context.Context, cfg config, client kubernetes.Interface, ln net.Listener) error {
	return serveStopping(ctx, cfg, client, ln, stopNode)
}

// serveStopping is serve with stop as the way it hands the node's shards over and closes it.
func serveStopping(ctx context.Context, cfg config, client kubernetes.Interface, ln net.Listener, stop func(*tenure.Node)) error {
	ob := orderbook.New(orderbook.NewHTTPJournal(cfg.journal, &http.Client{Timeout: httpTimeout}))

	var node atomic.Pointer[http.Handler]
	var stopping atomic.Bool
	srv := &http.Server{Handler: front(&node, &stopping), ReadHeaderTimeout: 10 * time.Second}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()

	kube := k8s.New(client, cfg.namespace, group)
	sctx, cancel := context.WithTimeout(ctx, startTimeout)
	n, err := tenure.Start(sctx, tenure.Config{
		Self:       tenure.Member{ID: cfg.podName, Addr: cfg.addr()},
		Membership: kube,
		Store:      kube,
		Slots:      cfg.slots,
		Spaces:     []tenure.Space{ob.Space()},
	})
	cancel()
	if err != nil {
		_ = srv.Close()
		return fmt.Errorf("start: %w", err)
	}
	mux := http.NewServeMux()
	mux.Handle(viewPath, viewhttp.Handler(n))
	mux.Handle("/", orderbook.NewServer(n, ob, cfg.podName))
	var h http.Handler = mux
	node.Store(&h)

	select {
	case err := <-serveErr:
		stop(n)
		return err
	case <-ctx.Done():
	}

	// Close each kept-alive connection after its next answer from now on, rather than all of
	// them at once: a client that reuses an idle connection just as the server closes it loses
	// its request's answer, and sends it again. srv.SetKeepAlivesEnabled(false) would close every
	// idle connection right here, while the clients still send orders to this pod, through the
	// Service too, whose kept-alive connections stay on this pod. The answers say Connection:
	// close instead. Once the node is closed, the pod keeps answering, with 503 and
	// Tenure-Unprocessed, for lingerTimeout, while the routers and the Service stop sending
	// here; the Shutdown below then closes the connections left idle.
	stopAt := time.Now()
	stopping.Store(true)
	stop(n)
	if d := min(lingerTimeout, time.Until(stopAt.Add(drainTimeout+closeTimeout))); d > 0 {
		t := time.NewTimer(d)
		select {
		case <-t.C:
		case err := <-serveErr:
			t.Stop()
			return err
		}
	}
	sd, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(sd); err != nil {
		// Requests still in flight do not hold the pod back: the node is closed already, so
		// cut them and exit 0 as the doc comment says.
		_ = srv.Close()
	}
	if err := <-serveErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// front is the pod's handler: until node holds the node's handler every path answers 503 with
// Tenure-Unprocessed, /healthz too, since nothing has served the request and a client may send
// it again, to any member; then /healthz answers 200 and every other path goes to the node.
// Once stopping is set, every answer says Connection: close, so that the server closes each
// connection after its next answer.
func front(node *atomic.Pointer[http.Handler], stopping *atomic.Bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if stopping.Load() {
			w.Header().Set("Connection", "close")
		}
		h := node.Load()
		switch {
		case h == nil:
			routehttp.Unavailable(w, time.Second)
		case r.URL.Path == "/healthz":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok\n"))
		default:
			(*h).ServeHTTP(w, r)
		}
	})
}

// stopNode hands the node's shards over and closes it: Drain for 25 s, then Close for 3 s. The
// HTTP server keeps answering meanwhile, so orders that still arrive are refused with a route
// to the new owner.
func stopNode(n *tenure.Node) {
	dctx, cancel := context.WithTimeout(context.Background(), drainTimeout)
	if err := n.Drain(dctx); err != nil {
		fmt.Fprintln(os.Stderr, "orderbook: drain:", err)
	}
	cancel()
	cctx, cancel := context.WithTimeout(context.Background(), closeTimeout)
	defer cancel()
	if err := n.Close(cctx); err != nil {
		fmt.Fprintln(os.Stderr, "orderbook: close:", err)
	}
}
