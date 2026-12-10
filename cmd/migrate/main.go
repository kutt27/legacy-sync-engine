package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	_ "github.com/microsoft/go-mssqldb"
)

func main() {
	driver := flag.String("driver", "", "target driver: postgres or mssql")
	dsn := flag.String("dsn", "", "connection string")
	dir := flag.String("dir", "", "directory of .sql files, applied in lexical order")
	database := flag.String("database", "legacy", "database to switch to for every MSSQL batch")
	wait := flag.Duration("wait", 90*time.Second, "how long to wait for the database to accept connections")
	flag.Parse()

	if *driver == "" || *dsn == "" || *dir == "" {
		log.Fatal("-driver, -dsn and -dir are required")
	}
	if *driver == "mssql" && !validIdentifier(*database) {
		log.Fatalf("invalid database name %q", *database)
	}

	dsnValue, dbDriver, err := resolveDSN(*driver, *dsn)
	if err != nil {
		log.Fatal(err)
	}

	db, err := sql.Open(dbDriver, dsnValue)
	if err != nil {
		log.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), *wait+5*time.Minute)
	defer cancel()

	if err := waitForDB(ctx, db, *wait); err != nil {
		log.Fatalf("connect: %v", err)
	}

	if *driver == "mssql" {
		create := fmt.Sprintf("IF DB_ID(N'%s') IS NULL CREATE DATABASE [%s]", *database, *database)
		if _, err := db.ExecContext(ctx, create); err != nil {
			log.Fatalf("create database: %v", err)
		}
		// database/sql resets the session between Execs, so switch the pool's
		// target database instead of issuing USE before each batch (USE would
		// also stop CREATE TRIGGER from being the first statement in its batch).
		dsnValue, err = withDatabase(dsnValue, *database)
		if err != nil {
			log.Fatalf("dsn: %v", err)
		}
		if err := db.Close(); err != nil {
			log.Fatalf("close: %v", err)
		}
		db, err = sql.Open(dbDriver, dsnValue)
		if err != nil {
			log.Fatalf("open database %s: %v", *database, err)
		}
		if err := waitForDB(ctx, db, *wait); err != nil {
			log.Fatalf("connect to %s: %v", *database, err)
		}
	}

	files, err := filepath.Glob(filepath.Join(*dir, "*.sql"))
	if err != nil {
		log.Fatalf("glob: %v", err)
	}
	sort.Strings(files)
	if len(files) == 0 {
		log.Fatalf("no .sql files found in %s", *dir)
	}

	for _, file := range files {
		body, err := os.ReadFile(file)
		if err != nil {
			log.Fatalf("read %s: %v", file, err)
		}
		for i, stmt := range splitStatements(*driver, string(body)) {
			if strings.TrimSpace(stmt) == "" {
				continue
			}
			if _, err := db.ExecContext(ctx, stmt); err != nil {
				log.Fatalf("%s statement %d: %v\n--- statement ---\n%s", filepath.Base(file), i+1, err, stmt)
			}
		}
		log.Printf("applied %s", filepath.Base(file))
	}
	log.Println("migrations complete")
}

func withDatabase(dsn, name string) (string, error) {
	u, err := url.Parse(dsn)
	if err != nil {
		return "", err
	}
	q := u.Query()
	q.Set("database", name)
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func validIdentifier(s string) bool {
	if s == "" {
		return false
	}
	for i, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r == '_':
		case r >= '0' && r <= '9' && i > 0:
		default:
			return false
		}
	}
	return true
}

func resolveDSN(driver, dsn string) (string, string, error) {
	switch driver {
	case "postgres":
		if !strings.Contains(dsn, "default_query_exec_mode") {
			sep := "?"
			if strings.Contains(dsn, "?") {
				sep = "&"
			}
			dsn += sep + "default_query_exec_mode=simple_protocol"
		}
		return dsn, "pgx", nil
	case "mssql":
		return dsn, "sqlserver", nil
	default:
		return "", "", fmt.Errorf("unsupported driver %q", driver)
	}
}

func waitForDB(ctx context.Context, db *sql.DB, wait time.Duration) error {
	deadline := time.Now().Add(wait)
	var last error
	for {
		pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		last = db.PingContext(pingCtx)
		cancel()
		if last == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return last
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

func splitStatements(driver, body string) []string {
	if driver != "mssql" {
		return []string{body}
	}
	var (
		out []string
		cur strings.Builder
	)
	for _, line := range strings.Split(body, "\n") {
		if strings.EqualFold(strings.TrimSpace(line), "GO") {
			out = append(out, cur.String())
			cur.Reset()
			continue
		}
		cur.WriteString(line)
		cur.WriteByte('\n')
	}
	return append(out, cur.String())
}
