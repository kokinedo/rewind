// Package pgtest gives each test its own throwaway Postgres database.
package pgtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// BaseDSN is the server tests connect to. Override with REWIND_TEST_DSN.
func BaseDSN() string {
	if v := os.Getenv("REWIND_TEST_DSN"); v != "" {
		return v
	}
	return "postgres://rewind:rewind@localhost:5441/rewind?sslmode=disable"
}

// NewDB creates an empty database and returns its DSN. The database is
// dropped when the test ends. If Postgres is unreachable the test is skipped,
// unless REWIND_REQUIRE_PG=1, in which case it fails (CI sets this so a
// missing database can never silently turn the integration tests off).
func NewDB(t testing.TB) string {
	t.Helper()
	dsn, drop, err := Create(context.Background())
	if err != nil {
		if os.Getenv("REWIND_REQUIRE_PG") == "1" {
			t.Fatalf("postgres required but unavailable: %v", err)
		}
		t.Skipf("postgres unavailable (%v); start it with `docker compose up -d` or set REWIND_TEST_DSN", err)
	}
	t.Cleanup(drop)
	return dsn
}

// Create makes a fresh database on the base server.
func Create(ctx context.Context) (dsn string, drop func(), err error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, BaseDSN())
	if err != nil {
		return "", nil, err
	}
	defer conn.Close(ctx)
	var b [6]byte
	_, _ = rand.Read(b[:])
	name := "rewind_t_" + hex.EncodeToString(b[:])
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		return "", nil, err
	}
	u, err := url.Parse(BaseDSN())
	if err != nil {
		return "", nil, err
	}
	u.Path = "/" + name
	drop = func() {
		c, err := pgx.Connect(context.Background(), BaseDSN())
		if err != nil {
			return
		}
		defer c.Close(context.Background())
		_, _ = c.Exec(context.Background(), fmt.Sprintf("DROP DATABASE IF EXISTS %s WITH (FORCE)", name))
	}
	return u.String(), drop, nil
}
