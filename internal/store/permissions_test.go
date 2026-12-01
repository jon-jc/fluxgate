package store_test

import (
	"context"
	"net/url"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/jon-jc/fluxgate/internal/store"
)

func TestRuntimeDatabasePermissions(t *testing.T) {
	db, _ := openDB(t)
	ctx := context.Background()
	// Tests require a disposable database controlled by TEST_DATABASE_URL.
	// The names intentionally match Terraform; each SET ROLE is transactional.
	for _, role := range []string{"fluxgate_ingest", "fluxgate_aggregator", "fluxgate_query"} {
		var exists bool
		if err := db.Pool().QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=$1)", role).Scan(&exists); err != nil {
			t.Fatal(err)
		}
		if !exists {
			if _, err := db.Pool().Exec(ctx, "CREATE ROLE "+role+" LOGIN CREATEDB CREATEROLE"); err != nil {
				t.Fatal(err)
			}
		}
	}
	for range 2 {
		if err := db.ProvisionRuntimeRoles(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.RequireRuntimeRole(ctx, "fluxgate-query-api"); err == nil {
		t.Fatal("owner credential accepted for query runtime")
	}
	dsn, err := url.Parse(os.Getenv(dsnEnvVar))
	if err != nil {
		t.Fatal(err)
	}
	params := dsn.Query()
	params.Set("options", "-c role=fluxgate_query")
	dsn.RawQuery = params.Encode()
	reader, err := store.Open(ctx, store.Config{DSN: dsn.String(), MaxConns: 1}, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if err := reader.RequireRuntimeRole(ctx, "fluxgate-query-api"); err != nil {
		t.Fatal(err)
	}
	if err := reader.RequireRuntimeRole(ctx, "fluxgate-ingest-api"); err == nil {
		t.Fatal("wrong service identity accepted")
	}
	for _, tc := range []struct {
		role, sql string
		allowed   bool
	}{
		{"fluxgate_query", "SELECT * FROM rollups LIMIT 1", true},
		{"fluxgate_query", "SELECT fluxgate_bucket_sum(buckets) FROM rollups WHERE false", true},
		{"fluxgate_query", "SELECT * FROM rollups_archive LIMIT 1", true},
		{"fluxgate_query", "DELETE FROM rollups_archive WHERE false", false},
		{"fluxgate_aggregator", "DELETE FROM rollups_archive WHERE false", true},
		{"fluxgate_aggregator", "UPDATE rollups_archive SET count=0 WHERE false", true},
		{"fluxgate_ingest", "SELECT * FROM rollups_archive LIMIT 1", false},
		{"fluxgate_query", "DELETE FROM rollups WHERE false", false},
		{"fluxgate_query", "SELECT * FROM ingest_requests LIMIT 1", false},
		{"fluxgate_query", "SELECT * FROM processed_batches LIMIT 1", false},
		{"fluxgate_query", "CREATE TABLE public.query_must_not_create(x int)", false},
		{"fluxgate_ingest", "UPDATE ingest_requests SET published=true WHERE false", true},
		{"fluxgate_ingest", "SELECT * FROM rollups LIMIT 1", false},
		{"fluxgate_ingest", "DELETE FROM ingest_requests WHERE false", false},
		{"fluxgate_ingest", "SELECT * FROM tenant_quota_buckets WHERE false FOR UPDATE", true},
		{"fluxgate_ingest", "UPDATE tenant_quota_buckets SET tokens=0 WHERE false", true},
		{"fluxgate_ingest", "DELETE FROM tenant_quota_buckets WHERE false", false},
		{"fluxgate_aggregator", "SELECT * FROM tenant_quota_buckets LIMIT 1", false},
		{"fluxgate_query", "SELECT * FROM tenant_quota_buckets LIMIT 1", false},
		{"fluxgate_aggregator", "DELETE FROM processed_batches WHERE false", true},
		{"fluxgate_aggregator", "DELETE FROM ingest_requests WHERE false", true},
		{"fluxgate_aggregator", "UPDATE rollups SET sum=0 WHERE false", true},
		{"fluxgate_aggregator", "SELECT * FROM schema_migrations LIMIT 1", false},
		{"fluxgate_query", "SELECT * FROM dead_letters LIMIT 1", true},
		{"fluxgate_query", "SELECT * FROM dead_letter_index_status", true},
		{"fluxgate_query", "DELETE FROM dead_letters WHERE false", false},
		{"fluxgate_query", "UPDATE dead_letters SET resolved_at = now() WHERE false", false},
		{"fluxgate_query", "INSERT INTO dead_letter_index_status (singleton, reported_at) VALUES (true, now())", false},
		{"fluxgate_ingest", "SELECT * FROM dead_letters LIMIT 1", false},
		{"fluxgate_ingest", "SELECT * FROM dead_letter_index_status", false},
		{"fluxgate_aggregator", "DELETE FROM dead_letter_index_status WHERE false", false},
	} {
		t.Run(tc.role+"/"+tc.sql, func(t *testing.T) {
			tx, err := db.Pool().Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback(ctx) }()
			if _, err = tx.Exec(ctx, "SET LOCAL ROLE "+tc.role); err != nil {
				t.Fatal(err)
			}
			_, err = tx.Exec(ctx, tc.sql)
			if (err == nil) != tc.allowed {
				t.Fatalf("allowed=%v, error=%v", tc.allowed, err)
			}
		})
	}

	// The index's own statements, run as the roles that run them in
	// production: a grant that covers the table but not what the statement
	// does with it -- a row lock, a join to the ledger -- fails only here.
	as := func(role string) *store.DB {
		t.Helper()
		params.Set("options", "-c role="+role)
		dsn.RawQuery = params.Encode()
		restricted, openErr := store.Open(ctx, store.Config{DSN: dsn.String(), MaxConns: 2}, discardLogger())
		if openErr != nil {
			t.Fatal(openErr)
		}
		t.Cleanup(restricted.Close)
		return restricted
	}
	aggregator, query := as("fluxgate_aggregator"), as("fluxgate_query")
	tenant := "t-" + deadLetterTenantSuffix()
	forgetDeadLetters(t, db, tenant)

	d := deadLetter(tenant, tenant+"-a", "batch-a", time.Now().UTC(), 0)
	if inserted, recordErr := aggregator.RecordDeadLetter(ctx, d); recordErr != nil || !inserted {
		t.Fatalf("the aggregator role could not index a dead letter: inserted=%v err=%v", inserted, recordErr)
	}
	if _, _, reconcileErr := aggregator.ReconcileDeadLetters(ctx, reconcileAll); reconcileErr != nil {
		t.Fatalf("the aggregator role could not reconcile: %v", reconcileErr)
	}
	if reportErr := aggregator.ReportDeadLetterIndex(ctx, true); reportErr != nil {
		t.Fatalf("the aggregator role could not report the index status: %v", reportErr)
	}
	if _, pruneErr := aggregator.PruneDeadLetters(ctx, 365*24*time.Hour); pruneErr != nil {
		t.Fatalf("the aggregator role could not prune: %v", pruneErr)
	}

	rows, listErr := query.DeadLetters(ctx, tenant, store.DeadLetterFilter{Limit: 10})
	if listErr != nil || len(rows) != 1 {
		t.Fatalf("the query role listed %d dead letters (err %v), want 1", len(rows), listErr)
	}
	if _, found, readErr := query.DeadLetter(ctx, tenant, d.ID); readErr != nil || !found {
		t.Fatalf("the query role could not read a dead letter: found=%v err=%v", found, readErr)
	}
	summary, summaryErr := query.DeadLetterSummary(ctx, tenant)
	if summaryErr != nil || summary.Open != 1 || summary.CheckedAt.IsZero() {
		t.Fatalf("the query role's summary = %+v (err %v), want one open and a checked time", summary, summaryErr)
	}
	if _, recordErr := query.RecordDeadLetter(ctx, deadLetter(tenant, tenant+"-b", "batch-b", time.Now().UTC(), 0)); recordErr == nil {
		t.Fatal("the query role indexed a dead letter; it must only read")
	}
}

func deadLetterTenantSuffix() string {
	return strconv.FormatInt(time.Now().UnixNano(), 36)
}
