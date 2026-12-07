// Copyright 2026 Benjamin Touchard (Kolapsis)
// SPDX-License-Identifier: Apache-2.0

package inventory

import (
	"net"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/kolapsis/palier/internal/docker"
)

var (
	traefikRule = regexp.MustCompile(`^traefik\.http\.routers\.([^.]+)\.rule$`)
	traefikHost = regexp.MustCompile(`Host\(([^)]*)\)`)
	caddyLabel  = regexp.MustCompile(`^caddy(_\d+)?$`)
)

// addresses returns the URLs of a service, from its labels, environment and ports, and the ports it publishes on every address of the host.
func addresses(labels map[string]string, env []string, ports []docker.Port) ([]string, []int) {
	var urls []string
	add := func(raw string) {
		if u, err := url.Parse(raw); err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != "" && !slices.Contains(urls, u.String()) {
			urls = append(urls, u.String())
		}
	}
	if v := strings.TrimSpace(labels["palier.url"]); v != "" {
		add(v)
	}
	if labels["traefik.enable"] != "false" {
		for key, rule := range labels {
			m := traefikRule.FindStringSubmatch(key)
			if m == nil {
				continue
			}
			prefix := "traefik.http.routers." + m[1] + "."
			scheme := "http"
			if labels[prefix+"tls"] == "true" || labels[prefix+"tls.certresolver"] != "" || strings.Contains(labels[prefix+"entrypoints"], "websecure") || strings.Contains(labels[prefix+"entrypoints"], "https") {
				scheme = "https"
			}
			for _, h := range traefikHost.FindAllStringSubmatch(rule, -1) {
				for host := range strings.SplitSeq(h[1], ",") {
					add(scheme + "://" + strings.Trim(strings.TrimSpace(host), "`\"'"))
				}
			}
		}
	}
	for key, value := range labels {
		if !caddyLabel.MatchString(key) {
			continue
		}
		for _, site := range strings.FieldsFunc(value, func(r rune) bool { return r == ',' || r == ' ' }) {
			switch {
			case strings.HasPrefix(site, "*"), strings.HasPrefix(site, ":"), strings.HasPrefix(site, "{"):
			case strings.Contains(site, "://"):
				add(site)
			default:
				add("https://" + site)
			}
		}
	}
	var virtual, secure string
	for _, e := range env {
		if v, ok := strings.CutPrefix(e, "VIRTUAL_HOST="); ok {
			virtual = v
		} else if v, ok := strings.CutPrefix(e, "LETSENCRYPT_HOST="); ok {
			secure = v
		}
	}
	for host := range strings.SplitSeq(virtual, ",") {
		if host = strings.TrimSpace(host); host != "" && !strings.ContainsAny(host, "*~") {
			add(map[bool]string{true: "https://", false: "http://"}[secure != ""] + host)
		}
	}
	slices.Sort(urls)
	var anywhere []int
	for _, p := range ports {
		switch ip := net.ParseIP(p.IP); {
		case p.PublicPort == 0 || p.Type != "tcp", ip != nil && ip.IsLoopback():
		case p.IP == "" || ip.IsUnspecified():
			if !slices.Contains(anywhere, p.PublicPort) {
				anywhere = append(anywhere, p.PublicPort)
			}
		default:
			add(portScheme(p.PublicPort) + "://" + net.JoinHostPort(p.IP, strconv.Itoa(p.PublicPort)))
		}
	}
	slices.Sort(anywhere)
	return urls, anywhere
}

func portScheme(port int) string {
	if port == 443 || port == 8443 {
		return "https"
	}
	return "http"
}

// PortURL returns the URL of a port published on every address, reached through host.
func PortURL(host string, port int) string {
	return portScheme(port) + "://" + net.JoinHostPort(host, strconv.Itoa(port))
}
