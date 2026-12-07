// Copyright 2026 Benjamin Touchard (Kolapsis)
// SPDX-License-Identifier: Apache-2.0

package inventory

import (
	"slices"
	"testing"

	"github.com/kolapsis/palier/internal/docker"
)

func TestAddresses(t *testing.T) {
	cases := []struct {
		name   string
		labels map[string]string
		env    []string
		ports  []docker.Port
		urls   []string
		any    []int
	}{
		{name: "traefik tls", labels: map[string]string{
			"traefik.http.routers.rame.rule":        "Host(`rame.example.com`) || Host(`www.example.com`, `b.example.com`)",
			"traefik.http.routers.rame.entrypoints": "websecure",
		}, urls: []string{"https://b.example.com", "https://rame.example.com", "https://www.example.com"}},
		{name: "traefik http", labels: map[string]string{"traefik.http.routers.a.rule": "Host(\"a.lan\") && PathPrefix(`/x`)"}, urls: []string{"http://a.lan"}},
		{name: "traefik disabled", labels: map[string]string{"traefik.enable": "false", "traefik.http.routers.a.rule": "Host(`a.lan`)"}},
		{name: "caddy", labels: map[string]string{"caddy": "a.example.com, http://b.lan", "caddy_1": "*.c.lan :8080"}, urls: []string{"http://b.lan", "https://a.example.com"}},
		{name: "nginx-proxy", env: []string{"VIRTUAL_HOST=a.lan,b.lan", "LETSENCRYPT_HOST=a.lan"}, urls: []string{"https://a.lan", "https://b.lan"}},
		{name: "label wins and is checked", labels: map[string]string{"palier.url": "javascript:alert(1)"}},
		{name: "label", labels: map[string]string{"palier.url": "https://app.lan/admin"}, urls: []string{"https://app.lan/admin"}},
		{name: "ports", ports: []docker.Port{
			{IP: "0.0.0.0", PrivatePort: 80, PublicPort: 8080, Type: "tcp"},
			{IP: "::", PrivatePort: 80, PublicPort: 8080, Type: "tcp"},
			{IP: "127.0.0.1", PrivatePort: 9000, PublicPort: 9000, Type: "tcp"},
			{IP: "0.0.0.0", PrivatePort: 53, PublicPort: 53, Type: "udp"},
			{PrivatePort: 5432, Type: "tcp"},
			{IP: "10.0.0.5", PrivatePort: 443, PublicPort: 443, Type: "tcp"},
		}, urls: []string{"https://10.0.0.5:443"}, any: []int{8080}},
	}
	for _, c := range cases {
		urls, anywhere := addresses(c.labels, c.env, c.ports)
		if !slices.Equal(urls, c.urls) || !slices.Equal(anywhere, c.any) {
			t.Errorf("%s: got %v %v, want %v %v", c.name, urls, anywhere, c.urls, c.any)
		}
	}
	if got := PortURL("::1", 8443); got != "https://[::1]:8443" {
		t.Errorf("PortURL: %s", got)
	}
}
