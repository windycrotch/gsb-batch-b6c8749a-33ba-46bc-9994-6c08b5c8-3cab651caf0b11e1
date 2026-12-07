// Command tlsproxy terminates TLS and forwards plain HTTP to an upstream. It
// exists so the local acceptance stack can exercise the Secure auth cookie the
// same way a browser on HTTPS would, without an external reverse proxy.
package main

import (
	"crypto/tls"
	"flag"
	"fmt"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
)

func main() {
	cert := flag.String("cert", "/tls/server.crt", "TLS certificate")
	key := flag.String("key", "/tls/server.key", "TLS key")
	upstream := flag.String("upstream", "dekho-eval-api:8000", "upstream host:port")
	listen := flag.String("listen", ":8443", "listen address")
	flag.Parse()

	target, err := url.Parse("http://" + *upstream)
	if err != nil {
		log.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		log.Printf("tlsproxy upstream error: %v", err)
		http.Error(w, "bad gateway", http.StatusBadGateway)
	}
	server := &http.Server{
		Addr:    *listen,
		Handler: proxy,
		TLSConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
		},
	}
	fmt.Println("tlsproxy listening on", *listen, "->", *upstream)
	log.Fatal(server.ListenAndServeTLS(*cert, *key))
}
