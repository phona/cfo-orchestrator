package testutil

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

// StartPostgres starts a Postgres container, runs migrations, and returns a connection pool.
func StartPostgres(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()

	pgContainer, err := postgres.Run(ctx,
		"postgres:15-alpine",
		postgres.WithDatabase("testdb"),
		postgres.WithUsername("test"),
		postgres.WithPassword("test"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(30*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("postgres: start container: %v", err)
	}
	t.Cleanup(func() {
		_ = pgContainer.Terminate(ctx)
	})

	connStr, err := pgContainer.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("postgres: connection string: %v", err)
	}

	pool, err := pgxpool.New(ctx, connStr)
	if err != nil {
		t.Fatalf("postgres: new pool: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
	})

	// Run migrations.
	migrationSQL := readMigration(t)
	if _, err := pool.Exec(ctx, migrationSQL); err != nil {
		t.Fatalf("postgres: run migration: %v", err)
	}

	return pool
}

func readMigration(t *testing.T) string {
	t.Helper()
	// Resolve path relative to this source file.
	_, thisFile, _, _ := runtime.Caller(0)
	migrationPath := filepath.Join(filepath.Dir(thisFile), "..", "..", "migrations", "001_create_user_profiles.sql")
	data, err := os.ReadFile(migrationPath)
	if err != nil {
		t.Fatalf("postgres: read migration: %v", err)
	}
	return string(data)
}
