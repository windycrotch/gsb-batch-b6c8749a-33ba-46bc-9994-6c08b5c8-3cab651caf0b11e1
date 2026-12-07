// Command migrateup applies the repository's .up.sql migrations to a fresh
// PostgreSQL database in filename order. It exists only so the local acceptance
// stack can bootstrap its schema without the golang-migrate CLI; production
// deployments keep using golang-migrate (see scripts/start_render_api.sh).
package main

import (
	"database/sql"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	_ "github.com/jackc/pgx/v5/stdlib"
)

func main() {
	dsn := flag.String("dsn", "", "PostgreSQL DSN")
	dir := flag.String("dir", "database/migrations", "migrations directory")
	flag.Parse()
	if *dsn == "" {
		fmt.Println("missing -dsn")
		os.Exit(2)
	}
	db, err := sql.Open("pgx", *dsn)
	if fatal(err) != nil {
		os.Exit(1)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS eval_schema_migrations (version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`); err != nil {
		fmt.Println("create tracking table:", err)
		os.Exit(1)
	}
	entries, err := os.ReadDir(*dir)
	if fatal(err) != nil {
		os.Exit(1)
	}
	var files []string
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasSuffix(name, ".up.sql") {
			files = append(files, name)
		}
	}
	sort.Strings(files)
	for _, name := range files {
		version := strings.TrimSuffix(name, ".up.sql")
		var applied bool
		if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM eval_schema_migrations WHERE version=$1)`, version).Scan(&applied); err != nil {
			fmt.Println("check version:", err)
			os.Exit(1)
		}
		if applied {
			continue
		}
		script, err := os.ReadFile(filepath.Join(*dir, name))
		if fatal(err) != nil {
			os.Exit(1)
		}
		tx, err := db.Begin()
		if fatal(err) != nil {
			os.Exit(1)
		}
		if _, err := tx.Exec(string(script)); err != nil {
			_ = tx.Rollback()
			fmt.Printf("apply %s: %v\n", name, err)
			os.Exit(1)
		}
		if _, err := tx.Exec(`INSERT INTO eval_schema_migrations(version) VALUES($1)`, version); err != nil {
			_ = tx.Rollback()
			fmt.Printf("record %s: %v\n", name, err)
			os.Exit(1)
		}
		if err := tx.Commit(); err != nil {
			fmt.Printf("commit %s: %v\n", name, err)
			os.Exit(1)
		}
		fmt.Println("applied", name)
	}
	fmt.Println("migrations up to date")
}

func fatal(err error) error {
	if err == nil {
		return nil
	}
	fmt.Println("fatal:", err)
	return err
}
