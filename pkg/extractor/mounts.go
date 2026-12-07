package extractor

import (
	"path"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/LadsonDavid/Malveon/pkg/graph"
)

// Express-style mounting: app.use('/api', require('./routes/items')) puts every
// route registered in routes/items.js under /api. Without following it, a
// route registered as '/items' never matched a call to '/api/items' and two
// routers both registering '/list' looked like a collision (found by audit,
// 2026-10-10).

type jsMount struct {
	prefix string // "" when mounted at the root
	spec   string // the module mounted, as written: './routes/items'
}

var (
	jsUseCall      = regexp.MustCompile(`\b\w+\.(?:use|route)\s*\(`) // Express app.use(prefix, router), Hono app.route(prefix, app)
	requireSpec    = regexp.MustCompile(`^require\s*\(\s*['"]([^'"]+)['"]\s*\)(?:\.\w+)?$`)
	plainIdent     = regexp.MustCompile(`^[A-Za-z_$][\w$]*$`)
	routerDeclCall = regexp.MustCompile(`\bRouter\s*\(`)
)

// scanJSMounts finds app.use([prefix,] router) calls whose router is a
// require('./x') or a name imported from a module. A prefix that isn't a plain
// literal makes the mount unknown, so it is skipped.
func scanJSMounts(src string) []jsMount {
	cm := newCodeMap(src, jsSyntax)
	var out []jsMount
	var imports map[string]string
	var useHits [][]int
	if containsAny(src, ".use", ".route") {
		useHits = jsUseCall.FindAllStringIndex(src, -1)
	}
	for _, m := range useHits {
		if !cm.codeAt(src, m[0]) {
			continue
		}
		args := splitTopLevelArgs(readArgsList(src, m[1]-1))
		if len(args) == 0 || args[0] == "" {
			continue
		}
		prefix := ""
		if c := args[0][0]; c == '\'' || c == '"' || c == '`' {
			p, ok := literalPath(args[0])
			if !ok {
				continue
			}
			prefix = p
		}
		target := args[len(args)-1]
		spec := ""
		if rm := requireSpec.FindStringSubmatch(target); rm != nil {
			spec = rm[1]
		} else if plainIdent.MatchString(target) {
			if imports == nil {
				imports = importTable(src) // once per file, and only if a .use(name) needs it
			}
			spec = imports[target]
		}
		if spec != "" {
			out = append(out, jsMount{prefix: prefix, spec: spec})
		}
	}
	return out
}

// jsRouterCount: how many Express-style Routers the file creates. One means the file's mount is
// the router's mount; two or more means each router is mounted somewhere else (ForgeGrowth's
// mcp.js: adminRouter at /api, apiRouter at /api/mcp/v1), so the file's real URLs are unknown.
func jsRouterCount(src string) int {
	cm := newCodeMap(src, jsSyntax)
	n := 0
	for _, m := range routerDeclCall.FindAllStringIndex(src, -1) {
		if cm.codeAt(src, m[0]) {
			n++
		}
	}
	return n
}

type mountEdge struct {
	from, to, prefix string
}

// applyMounts gives every route in a mounted file its mount prefix(es), and
// marks routes of a router file that nothing mounts as Unmounted: their real
// URL is unknown, so they can't be compared with other files' routes.
func applyMounts(g *graph.Graph, mounts map[string][]jsMount, routerFiles map[string]int) {
	bySlash := map[string]string{}
	for _, f := range g.Files {
		bySlash[filepath.ToSlash(f)] = f
	}
	byTarget := map[string][]mountEdge{}
	// Walk the mount records in file order rather than ranging the map: Go's map
	// iteration is randomized, and two mounts of the same router file would then
	// reach its routes in an order that differed between runs (and between one
	// core and many). g.Files is the walk order and each file's own mounts are
	// already in source order, so this makes the expanded node order fixed. The
	// lookup keeps the OS-form rel the map is keyed by (backslash on Windows),
	// not its slash form.
	for _, from := range g.Files {
		for _, m := range mounts[from] {
			bases, _ := specBases(from, m.spec)
			if to, ok := firstFile(bySlash, bases); ok && to != from {
				byTarget[to] = append(byTarget[to], mountEdge{from: from, to: to, prefix: m.prefix})
			}
		}
	}

	var prefixesOf func(file string, depth int) []string
	prefixesOf = func(file string, depth int) []string {
		edges := byTarget[file]
		if len(edges) == 0 || depth > 6 {
			return nil
		}
		seen := map[string]bool{}
		var out []string
		for _, e := range edges {
			parents := prefixesOf(e.from, depth+1)
			if len(parents) == 0 {
				parents = []string{""}
			}
			for _, p := range parents {
				if full := joinURL(p, e.prefix); !seen[full] {
					seen[full] = true
					out = append(out, full)
				}
			}
		}
		return out
	}

	nodes := make([]graph.Node, 0, len(g.Nodes))
	for _, n := range g.Nodes {
		if n.Kind != graph.RouteHandler || n.Confidence != graph.Extracted {
			nodes = append(nodes, n)
			continue
		}
		if ps := prefixesOf(n.File, 0); len(ps) > 0 {
			for _, p := range ps {
				c := n
				c.Path = joinURL(p, n.Path)
				c.Words = wordsFor(n.File, c.Path)
				c.Unmounted = c.Unmounted || routerFiles[n.File] >= 2
				nodes = append(nodes, c)
			}
			continue
		}
		if routerFiles[n.File] > 0 {
			n.Unmounted = true
		}
		nodes = append(nodes, n)
	}
	g.Nodes = nodes
}

// joinURL joins two URL parts with exactly one slash between them.
func joinURL(a, b string) string {
	a, b = strings.Trim(a, "/"), strings.Trim(b, "/")
	switch {
	case a == "" && b == "":
		return "/"
	case a == "":
		return "/" + b
	case b == "":
		return "/" + a
	}
	return "/" + a + "/" + b
}

// specBases are the project paths a module specifier may mean, relative to
// the importing file (see resolveImports). project is false for a bare name,
// which is a package unless it matches a project file.
func specBases(file, spec string) (bases []string, project bool) {
	dir := path.Dir(filepath.ToSlash(file))
	switch {
	case strings.HasPrefix(spec, "."):
		bases, project = []string{path.Join(dir, spec)}, true
	case strings.HasPrefix(spec, "@/"), strings.HasPrefix(spec, "~/"):
		bases, project = ancestorBases(dir, spec[2:], true), true
	case strings.HasPrefix(spec, "$lib/"):
		bases, project = []string{path.Join("src/lib", spec[5:])}, true // SvelteKit
	default:
		bases, project = ancestorBases(dir, spec, false), false
	}
	// TypeScript's ESM style writes the compiled name: './items.js' is items.ts.
	for _, b := range bases {
		for _, ext := range []string{".js", ".jsx", ".mjs", ".cjs"} {
			if strings.HasSuffix(b, ext) {
				bases = append(bases, strings.TrimSuffix(b, ext))
			}
		}
	}
	return bases, project
}

// ancestorBases lists where an alias or baseUrl import (`components/Button`, `@/utils/x`) can
// point: src/<rest> and <rest> under each folder from the importing file's own up to the project
// root, closest first. A package inside a monorepo has its own jsconfig/tsconfig, so
// `components/Elements` in newtab/src/features/ is newtab/src/components/Elements.
func ancestorBases(dir, rest string, withApp bool) []string {
	var out []string
	for d := dir; ; d = path.Dir(d) {
		if d == "." || d == "/" {
			d = ""
		}
		out = append(out, path.Join(d, "src", rest), path.Join(d, rest))
		if withApp {
			out = append(out, path.Join(d, "app", rest))
		}
		if d == "" {
			break
		}
	}
	return out
}
