package store

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"sort"
	"strconv"
	"strings"
	"time"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// Migrate applies embedded migrations in ascending version order. Versions
// already present in schema_migrations are skipped. Each migration runs inside
// a transaction; a failure rolls back and leaves the DB at the last good
// version, and the caller must refuse to start.
func (d *DB) Migrate(ctx context.Context) error {
	if _, err := d.write.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS schema_migrations (
    version    INTEGER PRIMARY KEY,
    applied_at INTEGER NOT NULL
);`); err != nil {
		return fmt.Errorf("store: create schema_migrations: %w", err)
	}

	entries, err := fs.ReadDir(migrationsFS, "migrations")
	if err != nil {
		return fmt.Errorf("store: read embedded migrations: %w", err)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })

	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		version, err := migrationVersion(entry.Name())
		if err != nil {
			return err
		}

		var applied int
		if err := d.write.QueryRowContext(ctx,
			`SELECT COUNT(1) FROM schema_migrations WHERE version = ?`, version,
		).Scan(&applied); err != nil {
			return fmt.Errorf("store: check migration %d: %w", version, err)
		}
		if applied > 0 {
			continue
		}

		script, err := migrationsFS.ReadFile("migrations/" + entry.Name())
		if err != nil {
			return fmt.Errorf("store: read migration %s: %w", entry.Name(), err)
		}

		tx, err := d.write.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("store: begin migration %d: %w", version, err)
		}
		for _, stmt := range splitStatements(string(script)) {
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				_ = tx.Rollback()
				return fmt.Errorf("store: migration %d (%s): %w", version, entry.Name(), err)
			}
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)`,
			version, time.Now().UTC().UnixMilli()); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("store: record migration %d: %w", version, err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("store: commit migration %d: %w", version, err)
		}
	}
	return nil
}

// SchemaVersion returns the highest applied migration version, i.e. the
// logical SQLite schema version surfaced by GET /v1/version (§12.2). A database
// with no applied migrations reports 0 rather than an error so the endpoint
// stays readable during a first boot.
func (d *DB) SchemaVersion(ctx context.Context) (int, error) {
	var version int
	err := d.read.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(version), 0) FROM schema_migrations`).Scan(&version)
	if err != nil {
		return 0, fmt.Errorf("store: read schema version: %w", err)
	}
	return version, nil
}

func migrationVersion(name string) (int, error) {
	base := strings.TrimSuffix(name, ".sql")
	prefix := base
	if i := strings.IndexByte(base, '_'); i >= 0 {
		prefix = base[:i]
	}
	v, err := strconv.Atoi(prefix)
	if err != nil || v <= 0 {
		return 0, fmt.Errorf("store: migration %q must start with a positive version", name)
	}
	return v, nil
}

// splitStatements splits a .sql file on semicolons while ignoring semicolons
// inside line comments, quoted literals and CREATE TRIGGER ... BEGIN ... END
// bodies. The embedded migrations are plain DDL plus append-only audit
// triggers, so this stays intentionally small.
func splitStatements(script string) []string {
	const (
		normal = iota
		singleQuote
		doubleQuote
		lineComment
	)

	var (
		out        []string
		b          strings.Builder
		word       strings.Builder
		state      = normal
		hasCreate  bool
		inTrigger  bool
		blockDepth int
	)
	flushWord := func() {
		if word.Len() == 0 {
			return
		}
		switch strings.ToUpper(word.String()) {
		case "CREATE":
			hasCreate = true
		case "TRIGGER":
			if hasCreate {
				inTrigger = true
			}
		case "BEGIN":
			if inTrigger {
				blockDepth++
			}
		case "END":
			if inTrigger && blockDepth > 0 {
				blockDepth--
			}
		}
		word.Reset()
	}
	flush := func() {
		flushWord()
		if hasSQL(b.String()) {
			out = append(out, b.String())
		}
		b.Reset()
		hasCreate = false
		inTrigger = false
		blockDepth = 0
	}

	for i := 0; i < len(script); i++ {
		c := script[i]
		switch state {
		case normal:
			switch {
			case c == '-' && i+1 < len(script) && script[i+1] == '-':
				flushWord()
				state = lineComment
				i++
			case c == '\'':
				flushWord()
				state = singleQuote
				b.WriteByte(c)
			case c == '"':
				flushWord()
				state = doubleQuote
				b.WriteByte(c)
			case c == ';':
				flushWord()
				if blockDepth > 0 {
					b.WriteByte(c)
				} else {
					flush()
				}
			case isSQLWordByte(c):
				word.WriteByte(c)
				b.WriteByte(c)
			default:
				flushWord()
				b.WriteByte(c)
			}
		case singleQuote:
			b.WriteByte(c)
			if c == '\'' {
				if i+1 < len(script) && script[i+1] == '\'' {
					b.WriteByte(script[i+1])
					i++
				} else {
					state = normal
				}
			}
		case doubleQuote:
			b.WriteByte(c)
			if c == '"' {
				if i+1 < len(script) && script[i+1] == '"' {
					b.WriteByte(script[i+1])
					i++
				} else {
					state = normal
				}
			}
		case lineComment:
			if c == '\n' {
				b.WriteByte(c)
				state = normal
			}
		}
	}
	flush()
	return out
}

func isSQLWordByte(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}

func hasSQL(part string) bool {
	for _, line := range strings.Split(part, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "--") {
			continue
		}
		return true
	}
	return false
}
