// Package pgutil has small Postgres helpers shared by the commands.
package pgutil

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// WithDatabase returns dsn pointed at another database on the same server.
func WithDatabase(dsn, name string) (string, error) {
	u, err := url.Parse(dsn)
	if err != nil {
		return "", err
	}
	u.Path = "/" + name
	return u.String(), nil
}

// DatabaseName returns the database a DSN points at.
func DatabaseName(dsn string) string {
	u, err := url.Parse(dsn)
	if err != nil {
		return ""
	}
	return strings.TrimPrefix(u.Path, "/")
}

func admin(ctx context.Context, dsn string) (*pgx.Conn, error) {
	adminDSN, err := WithDatabase(dsn, "postgres")
	if err != nil {
		return nil, err
	}
	return pgx.Connect(ctx, adminDSN)
}

func ident(name string) (string, error) {
	for _, r := range name {
		if !(r == '_' || r >= 'a' && r <= 'z' || r >= '0' && r <= '9') {
			return "", fmt.Errorf("unsafe database name %q", name)
		}
	}
	return name, nil
}

// EnsureDatabase creates the database a DSN points at if it does not exist.
func EnsureDatabase(ctx context.Context, dsn string) error {
	conn, err := pgx.Connect(ctx, dsn)
	if err == nil {
		return conn.Close(ctx)
	}
	var pg *pgconn.PgError
	if !errors.As(err, &pg) || pg.Code != "3D000" {
		return err
	}
	name, err := ident(DatabaseName(dsn))
	if err != nil {
		return err
	}
	a, err := admin(ctx, dsn)
	if err != nil {
		return err
	}
	defer a.Close(ctx)
	_, err = a.Exec(ctx, "CREATE DATABASE "+name)
	if errors.As(err, &pg) && pg.Code == "42P04" { // created concurrently
		return nil
	}
	return err
}

// RecreateDatabase drops and recreates the database a DSN points at.
func RecreateDatabase(ctx context.Context, dsn string) error {
	name, err := ident(DatabaseName(dsn))
	if err != nil {
		return err
	}
	a, err := admin(ctx, dsn)
	if err != nil {
		return err
	}
	defer a.Close(ctx)
	if _, err := a.Exec(ctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)"); err != nil {
		return err
	}
	_, err = a.Exec(ctx, "CREATE DATABASE "+name)
	return err
}

// DropDatabase drops the database a DSN points at.
func DropDatabase(ctx context.Context, dsn string) error {
	name, err := ident(DatabaseName(dsn))
	if err != nil {
		return err
	}
	a, err := admin(ctx, dsn)
	if err != nil {
		return err
	}
	defer a.Close(ctx)
	_, err = a.Exec(ctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
	return err
}
