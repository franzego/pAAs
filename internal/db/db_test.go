package db

import (
	"path/filepath"
	"testing"
)

func TestOpenAndConstraints(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "paas.db")

	conn, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer conn.Close()

	// Verify PRAGMAs.
	var journalMode string
	if err := conn.QueryRow(`PRAGMA journal_mode`).Scan(&journalMode); err != nil {
		t.Fatalf("query journal_mode: %v", err)
	}
	if journalMode != "wal" {
		t.Fatalf("expected journal_mode=wal, got %q", journalMode)
	}

	var busyTimeout int
	if err := conn.QueryRow(`PRAGMA busy_timeout`).Scan(&busyTimeout); err != nil {
		t.Fatalf("query busy_timeout: %v", err)
	}
	if busyTimeout != 5000 {
		t.Fatalf("expected busy_timeout=5000, got %d", busyTimeout)
	}

	var foreignKeys int
	if err := conn.QueryRow(`PRAGMA foreign_keys`).Scan(&foreignKeys); err != nil {
		t.Fatalf("query foreign_keys: %v", err)
	}
	if foreignKeys != 1 {
		t.Fatalf("expected foreign_keys=1, got %d", foreignKeys)
	}

	// Insert a service.
	_, err = conn.Exec(
		`INSERT INTO services (id, name, repo_url, domain) VALUES (?, ?, ?, ?)`,
		"svc-1", "myapp", "https://github.com/example/myapp", "myapp.localhost",
	)
	if err != nil {
		t.Fatalf("insert service: %v", err)
	}

	// Active (building) and queued deployments CAN coexist for the same service.
	_, err = conn.Exec(
		`INSERT INTO deployments (id, service_id, status) VALUES (?, ?, ?)`,
		"dep-1", "svc-1", "building",
	)
	if err != nil {
		t.Fatalf("insert active deployment: %v", err)
	}
	_, err = conn.Exec(
		`INSERT INTO deployments (id, service_id, status) VALUES (?, ?, ?)`,
		"dep-2", "svc-1", "queued",
	)
	if err != nil {
		t.Fatalf("insert queued deployment alongside building: %v", err)
	}

	// Second active deployment (starting while building) must fail.
	_, err = conn.Exec(
		`INSERT INTO deployments (id, service_id, status) VALUES (?, ?, ?)`,
		"dep-3", "svc-1", "starting",
	)
	if err == nil {
		t.Fatal("expected error inserting second active deployment, got nil")
	}

	// Second queued deployment must fail (coalescing index).
	_, err = conn.Exec(
		`INSERT INTO deployments (id, service_id, status) VALUES (?, ?, ?)`,
		"dep-4", "svc-1", "queued",
	)
	if err == nil {
		t.Fatal("expected error inserting second queued deployment, got nil")
	}

	// Promote dep-1 to live, then verify idx_one_live_per_service blocks a second live deployment.
	_, err = conn.Exec(`UPDATE deployments SET status = 'live' WHERE id = 'dep-1'`)
	if err != nil {
		t.Fatalf("promote dep-1 to live: %v", err)
	}
	_, err = conn.Exec(
		`INSERT INTO deployments (id, service_id, status) VALUES (?, ?, ?)`,
		"dep-5", "svc-1", "live",
	)
	if err == nil {
		t.Fatal("expected error inserting second live deployment, got nil")
	}

	// Verify idx_one_standby_per_service allows one standby and blocks a second.
	_, err = conn.Exec(
		`INSERT INTO deployments (id, service_id, status) VALUES (?, ?, ?)`,
		"dep-6", "svc-1", "standby",
	)
	if err != nil {
		t.Fatalf("insert first standby deployment: %v", err)
	}
	_, err = conn.Exec(
		`INSERT INTO deployments (id, service_id, status) VALUES (?, ?, ?)`,
		"dep-7", "svc-1", "standby",
	)
	if err == nil {
		t.Fatal("expected error inserting second standby deployment, got nil")
	}

	// Verify idempotent re-open on the same file.
	if err := conn.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}
	conn2, err := Open(dbPath)
	if err != nil {
		t.Fatalf("re-open failed: %v", err)
	}
	_ = conn2.Close()
}
