package config

import (
	"strings"
	"testing"
	"time"
)

// env builds a lookupFunc backed by a map, standing in for the process
// environment.
func env(kv map[string]string) lookupFunc {
	return func(key string) (string, bool) {
		v, ok := kv[key]
		return v, ok
	}
}

func TestLoadDefaults(t *testing.T) {
	cfg, err := load(env(nil), "fluxgate-ingest-api", Requirements{})
	if err != nil {
		t.Fatalf("load with empty environment: %v", err)
	}

	if cfg.Service != "fluxgate-ingest-api" {
		t.Errorf("Service = %q, want fluxgate-ingest-api", cfg.Service)
	}
	if cfg.Environment != EnvLocal {
		t.Errorf("Environment = %q, want local", cfg.Environment)
	}
	if cfg.HTTP.Addr != ":8080" {
		t.Errorf("HTTP.Addr = %q, want :8080", cfg.HTTP.Addr)
	}
	if cfg.HTTP.MaxRequestBytes != 4<<20 {
		t.Errorf("HTTP.MaxRequestBytes = %d, want %d", cfg.HTTP.MaxRequestBytes, 4<<20)
	}
	if cfg.HTTP.ReadHeaderTimeout != 5*time.Second {
		t.Errorf("HTTP.ReadHeaderTimeout = %v, want 5s", cfg.HTTP.ReadHeaderTimeout)
	}
	if cfg.Log.Format != "json" {
		t.Errorf("Log.Format = %q, want json", cfg.Log.Format)
	}
}

func TestQueryOriginsAreExplicitAndSecure(t *testing.T) {
	for _, value := range []string{"*", "null", "https://*.example.com", "https://docs.example.com/path", "https://u:p@docs.example.com", "https://docs.example.com?token=x", "http://docs.example.com"} {
		_, err := load(env(map[string]string{"ENVIRONMENT": "prod", "QUERY_ALLOWED_ORIGINS": value}), "query", Requirements{})
		if err == nil || !strings.Contains(err.Error(), "QUERY_ALLOWED_ORIGINS") {
			t.Fatalf("accepted unsafe origin %q: %v", value, err)
		}
	}
	cfg, err := load(env(map[string]string{"ENVIRONMENT": "prod", "QUERY_ALLOWED_ORIGINS": " https://docs.example.com/,https://app.example.com "}), "query", Requirements{})
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Query.AllowedOrigins) != 2 || cfg.Query.AllowedOrigins[0] != "https://docs.example.com" {
		t.Fatalf("origins: %v", cfg.Query.AllowedOrigins)
	}
}

func TestProductionInfrastructureSafeguards(t *testing.T) {
	for _, tc := range []struct{ key, value string }{
		{"PUBSUB_EMULATOR_HOST", "localhost:8681"},
		{"DATABASE_MIGRATE", "true"},
		{"LEDGER_RETENTION", "24h"},
	} {
		t.Run(tc.key, func(t *testing.T) {
			values := map[string]string{"ENVIRONMENT": "prod", "DATABASE_URL": "postgres://db/fluxgate", "GCP_PROJECT_ID": "test", "PUBSUB_BOOTSTRAP": "false"}
			values[tc.key] = tc.value
			_, err := load(env(values), "aggregator", Requirements{Database: true, Aggregator: true, PubSub: true})
			if err == nil || !strings.Contains(err.Error(), tc.key) {
				t.Fatalf("wanted %s rejection, got %v", tc.key, err)
			}
		})
	}
	_, err := load(env(map[string]string{"DATABASE_URL": "postgres://db/fluxgate", "AGGREGATOR_WINDOW_SIZE": "0s"}), "query", Requirements{Database: true})
	if err != nil {
		t.Fatalf("query must not validate unused aggregator settings: %v", err)
	}
}

func TestDeployedIngestRequiresSharedRetryStorage(t *testing.T) {
	for _, tier := range []string{"staging", "prod"} {
		_, err := load(env(map[string]string{"ENVIRONMENT": tier}), "ingest", Requirements{Ingest: true})
		if err == nil || !strings.Contains(err.Error(), "DATABASE_URL") {
			t.Fatalf("tier=%s err=%v", tier, err)
		}
		_, err = load(env(map[string]string{"ENVIRONMENT": tier, "DATABASE_URL": "postgres://db/fluxgate"}), "ingest", Requirements{Ingest: true})
		if err != nil {
			t.Fatalf("valid shared retry config: %v", err)
		}
	}
}

func TestLoadOverrides(t *testing.T) {
	cfg, err := load(env(map[string]string{
		"SERVICE_NAME":             "fluxgate-test",
		"ENVIRONMENT":              "prod",
		"API_KEYS":                 `[{"key_id":"k1","tenant_id":"t","secret_sha256":"x"}]`,
		"GCP_PROJECT_ID":           "fluxgate-test",
		"HTTP_ADDR":                ":9999",
		"HTTP_READ_HEADER_TIMEOUT": "2s",
		"HTTP_HANDLER_TIMEOUT":     "3s",
		"HTTP_MAX_REQUEST_BYTES":   "8MB",
		"HTTP_TRUST_PROXY_HEADER":  "true",
		"LOG_LEVEL":                "DEBUG",
		"LOG_FORMAT":               "TEXT",
		"SHUTDOWN_DRAIN_TIMEOUT":   "45s",
	}), "fluxgate-ingest-api", Requirements{Auth: true})
	if err != nil {
		t.Fatalf("load: %v", err)
	}

	if cfg.Service != "fluxgate-test" {
		t.Errorf("Service = %q", cfg.Service)
	}
	if !cfg.Environment.IsProduction() {
		t.Error("Environment.IsProduction() = false, want true for prod")
	}
	if cfg.HTTP.Addr != ":9999" {
		t.Errorf("HTTP.Addr = %q, want :9999", cfg.HTTP.Addr)
	}
	if cfg.HTTP.MaxRequestBytes != 8<<20 {
		t.Errorf("HTTP.MaxRequestBytes = %d, want %d", cfg.HTTP.MaxRequestBytes, 8<<20)
	}
	if !cfg.HTTP.TrustedProxyHeader {
		t.Error("HTTP.TrustedProxyHeader = false, want true")
	}
	// Level and format are case-insensitive so that operators are not tripped
	// up by shouting an environment variable.
	if cfg.Log.Level != "debug" {
		t.Errorf("Log.Level = %q, want debug", cfg.Log.Level)
	}
	if cfg.Log.Format != "text" {
		t.Errorf("Log.Format = %q, want text", cfg.Log.Format)
	}
	if cfg.Shutdown.DrainTimeout != 45*time.Second {
		t.Errorf("Shutdown.DrainTimeout = %v, want 45s", cfg.Shutdown.DrainTimeout)
	}
}

func TestLoadPortOverridesAddr(t *testing.T) {
	// Managed platforms such as Cloud Run dictate the port; it must win.
	cfg, err := load(env(map[string]string{
		"HTTP_ADDR": ":8080",
		"PORT":      "8081",
	}), "fluxgate-ingest-api", Requirements{})
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.HTTP.Addr != ":8081" {
		t.Errorf("HTTP.Addr = %q, want :8081 (PORT must win)", cfg.HTTP.Addr)
	}
}

func TestLoadBlankValueFallsBackToDefault(t *testing.T) {
	// An unset variable and one exported as the empty string are the same
	// thing in practice; both must yield the default.
	cfg, err := load(env(map[string]string{"HTTP_ADDR": "   "}), "fluxgate-ingest-api", Requirements{})
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.HTTP.Addr != ":8080" {
		t.Errorf("HTTP.Addr = %q, want :8080", cfg.HTTP.Addr)
	}
}

func TestLoadReportsEveryProblemAtOnce(t *testing.T) {
	_, err := load(env(map[string]string{
		"ENVIRONMENT":            "banana",
		"LOG_LEVEL":              "loud",
		"HTTP_READ_TIMEOUT":      "soon",
		"HTTP_MAX_REQUEST_BYTES": "-1",
	}), "fluxgate-ingest-api", Requirements{})
	if err == nil {
		t.Fatal("load: expected an error, got nil")
	}

	// A single boot attempt should surface every misconfiguration rather than
	// forcing an operator through one redeploy per typo.
	for _, want := range []string{
		"ENVIRONMENT",
		"LOG_LEVEL",
		"HTTP_READ_TIMEOUT",
		"HTTP_MAX_REQUEST_BYTES",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not mention %s:\n%v", want, err)
		}
	}
}

func TestLoadRejectsHandlerTimeoutAtOrAboveWriteTimeout(t *testing.T) {
	for _, tc := range []struct{ name, handler, write string }{
		{"equal", "10s", "10s"},
		{"longer", "30s", "10s"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := load(env(map[string]string{
				"HTTP_HANDLER_TIMEOUT": tc.handler,
				"HTTP_WRITE_TIMEOUT":   tc.write,
			}), "fluxgate-ingest-api", Requirements{})
			if err == nil {
				t.Fatal("expected an error, got nil")
			}
			if !strings.Contains(err.Error(), "HTTP_HANDLER_TIMEOUT") {
				t.Errorf("error does not mention HTTP_HANDLER_TIMEOUT:\n%v", err)
			}
		})
	}
}

func TestLoaderBytes(t *testing.T) {
	tests := []struct {
		in      string
		want    int64
		wantErr bool
	}{
		{in: "1024", want: 1024},
		{in: "1KB", want: 1 << 10},
		{in: "4MB", want: 4 << 20},
		{in: "2gb", want: 2 << 30},
		{in: "16m", want: 16 << 20},
		{in: "0", wantErr: true},
		{in: "-5", wantErr: true},
		{in: "big", wantErr: true},
		{in: "12TB", wantErr: true},
		{in: "9223372036854775807MB", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.in, func(t *testing.T) {
			l := &loader{lookup: env(map[string]string{"SIZE": tc.in})}
			got := l.bytes("SIZE", -1)

			if tc.wantErr {
				if l.err() == nil {
					t.Fatalf("bytes(%q) = %d, want an error", tc.in, got)
				}
				return
			}
			if l.err() != nil {
				t.Fatalf("bytes(%q): unexpected error: %v", tc.in, l.err())
			}
			if got != tc.want {
				t.Errorf("bytes(%q) = %d, want %d", tc.in, got, tc.want)
			}
		})
	}
}

func TestEnvironmentIsProduction(t *testing.T) {
	for env, want := range map[Environment]bool{
		EnvLocal:   false,
		EnvDev:     false,
		EnvStaging: true,
		EnvProd:    true,
	} {
		if got := env.IsProduction(); got != want {
			t.Errorf("%s.IsProduction() = %v, want %v", env, got, want)
		}
	}
}

// TestAuthDefaultsOffOnlyLocally keeps a fresh clone runnable with no setup,
// without letting that convenience follow the code to a deployed tier.
func TestAuthDefaultsOffOnlyLocally(t *testing.T) {
	local, err := load(env(map[string]string{"ENVIRONMENT": "local"}), "fluxgate-ingest-api", Requirements{Auth: true})
	if err != nil {
		t.Fatalf("local: %v", err)
	}
	if !local.Auth.Disabled {
		t.Error("local tier requires credentials by default; a fresh clone should just run")
	}

	// Every other tier defaults to requiring credentials, so omitting them is
	// a boot failure rather than a silently open endpoint.
	if _, err := load(env(map[string]string{"ENVIRONMENT": "dev"}), "fluxgate-ingest-api", Requirements{Auth: true}); err == nil {
		t.Error("dev tier booted with no API keys and no explicit AUTH_DISABLED")
	}
}

// TestAuthCannotBeDisabledInProduction is the safeguard that matters most: an
// unauthenticated ingest endpoint would let anyone write into any tenant's
// data, so it must be impossible to configure rather than merely discouraged.
func TestAuthCannotBeDisabledInProduction(t *testing.T) {
	for _, tier := range []string{"staging", "prod"} {
		t.Run(tier, func(t *testing.T) {
			_, err := load(env(map[string]string{
				"ENVIRONMENT":   tier,
				"AUTH_DISABLED": "true",
			}), "fluxgate-ingest-api", Requirements{Auth: true})
			if err == nil {
				t.Fatalf("AUTH_DISABLED=true was accepted on the %s tier", tier)
			}
			if !strings.Contains(err.Error(), "AUTH_DISABLED") {
				t.Errorf("error does not mention AUTH_DISABLED:\n%v", err)
			}
		})
	}
}

func TestAuthRequiresAKeySourceWhenEnabled(t *testing.T) {
	_, err := load(env(map[string]string{"ENVIRONMENT": "prod"}), "fluxgate-ingest-api", Requirements{Auth: true})
	if err == nil {
		t.Fatal("expected an error when authentication is on but no keys are configured")
	}
	if !strings.Contains(err.Error(), "API_KEYS") {
		t.Errorf("error does not mention API_KEYS:\n%v", err)
	}

	// Either source satisfies the requirement.
	for _, source := range []string{"API_KEYS", "API_KEYS_FILE"} {
		t.Run(source, func(t *testing.T) {
			if _, err := load(env(map[string]string{
				"ENVIRONMENT":    "prod",
				"GCP_PROJECT_ID": "fluxgate-test",
				source:           "value",
			}), "fluxgate-ingest-api", Requirements{Auth: true}); err != nil {
				t.Errorf("load with %s set: %v", source, err)
			}
		})
	}
}

// TestBurstMustAdmitAFullBatch rejects a quota that would refuse every
// conforming request no matter how long the client waited.
func TestBurstMustAdmitAFullBatch(t *testing.T) {
	_, err := load(env(map[string]string{
		"INGEST_MAX_POINTS_PER_BATCH": "1000",
		"RATE_LIMIT_BURST":            "500",
	}), "fluxgate-ingest-api", Requirements{})
	if err == nil {
		t.Fatal("a burst smaller than one batch was accepted")
	}
	if !strings.Contains(err.Error(), "RATE_LIMIT_BURST") {
		t.Errorf("error does not mention RATE_LIMIT_BURST:\n%v", err)
	}
}

func TestIngestDefaults(t *testing.T) {
	cfg, err := load(env(nil), "fluxgate-ingest-api", Requirements{})
	if err != nil {
		t.Fatalf("load: %v", err)
	}

	if cfg.Ingest.MaxPointsPerBatch != 1000 {
		t.Errorf("MaxPointsPerBatch = %d, want 1000", cfg.Ingest.MaxPointsPerBatch)
	}
	if cfg.Ingest.MaxClockSkew != 5*time.Minute {
		t.Errorf("MaxClockSkew = %v, want 5m", cfg.Ingest.MaxClockSkew)
	}
	if cfg.Ingest.RateLimitPointsPerSecond != 10_000 {
		t.Errorf("RateLimitPointsPerSecond = %g, want 10000", cfg.Ingest.RateLimitPointsPerSecond)
	}
	if cfg.Ingest.IdempotencyTTL != 24*time.Hour {
		t.Errorf("IdempotencyTTL = %v, want 24h", cfg.Ingest.IdempotencyTTL)
	}
}

func TestLoaderNumericParsing(t *testing.T) {
	_, err := load(env(map[string]string{
		"INGEST_MAX_POINTS_PER_BATCH":  "lots",
		"RATE_LIMIT_POINTS_PER_SECOND": "fast",
	}), "fluxgate-ingest-api", Requirements{})
	if err == nil {
		t.Fatal("expected an error for unparseable numbers")
	}
	for _, want := range []string{"INGEST_MAX_POINTS_PER_BATCH", "RATE_LIMIT_POINTS_PER_SECOND"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not mention %s:\n%v", want, err)
		}
	}
}

// TestAuthIsNotRequiredOfBackgroundServices keeps a consumer from failing to
// boot over a setting it never reads: the aggregator has no callers to
// authenticate.
func TestAuthIsNotRequiredOfBackgroundServices(t *testing.T) {
	cfg, err := load(env(map[string]string{
		"ENVIRONMENT":    "prod",
		"GCP_PROJECT_ID": "fluxgate",
		"DATABASE_URL":   "postgres://localhost/fluxgate",
	}), "fluxgate-aggregator", Requirements{Database: true, Aggregator: true})
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.Service != "fluxgate-aggregator" {
		t.Errorf("Service = %q, want the name the binary supplied", cfg.Service)
	}
}

func TestDatabaseIsRequiredWhenDeclared(t *testing.T) {
	_, err := load(env(map[string]string{
		"ENVIRONMENT":    "prod",
		"GCP_PROJECT_ID": "fluxgate",
	}), "fluxgate-aggregator", Requirements{Database: true, Aggregator: true})
	if err == nil {
		t.Fatal("load succeeded with no DATABASE_URL for a service that needs one")
	}
	if !strings.Contains(err.Error(), "DATABASE_URL") {
		t.Errorf("error does not mention DATABASE_URL:\n%v", err)
	}

	// A service that does not declare it must not be held to it.
	if _, err := load(env(map[string]string{
		"ENVIRONMENT":    "prod",
		"GCP_PROJECT_ID": "fluxgate",
		"API_KEYS":       "[]",
	}), "fluxgate-ingest-api", Requirements{Auth: true}); err != nil {
		t.Errorf("a service without a database requirement was rejected: %v", err)
	}
}

// TestFlushIntervalMustNotExceedTheWindow: a longer interval means every rollup
// is stale by the difference before anyone can read it.
func TestFlushIntervalMustNotExceedTheWindow(t *testing.T) {
	_, err := load(env(map[string]string{
		"DATABASE_URL":              "postgres://localhost/fluxgate",
		"AGGREGATOR_WINDOW_SIZE":    "1m",
		"AGGREGATOR_FLUSH_INTERVAL": "5m",
	}), "fluxgate-aggregator", Requirements{Database: true, Aggregator: true})
	if err == nil {
		t.Fatal("a flush interval longer than the window was accepted")
	}
	if !strings.Contains(err.Error(), "AGGREGATOR_FLUSH_INTERVAL") {
		t.Errorf("error does not mention AGGREGATOR_FLUSH_INTERVAL:\n%v", err)
	}
}

// TestLedgerRetentionMustOutliveTheWindow: pruning the delivery ledger sooner
// would let a redelivered batch be counted a second time.
func TestLedgerRetentionMustOutliveTheWindow(t *testing.T) {
	_, err := load(env(map[string]string{
		"DATABASE_URL":           "postgres://localhost/fluxgate",
		"AGGREGATOR_WINDOW_SIZE": "10m",
		"LEDGER_RETENTION":       "1m",
	}), "fluxgate-aggregator", Requirements{Database: true, Aggregator: true})
	if err == nil {
		t.Fatal("a ledger retention shorter than the window was accepted")
	}
	if !strings.Contains(err.Error(), "LEDGER_RETENTION") {
		t.Errorf("error does not mention LEDGER_RETENTION:\n%v", err)
	}
}

func TestAggregatorDefaults(t *testing.T) {
	cfg, err := load(env(map[string]string{
		"DATABASE_URL": "postgres://localhost/fluxgate",
	}), "fluxgate-aggregator", Requirements{Database: true, Aggregator: true})
	if err != nil {
		t.Fatalf("load: %v", err)
	}

	if cfg.Aggregator.WindowSize != time.Minute {
		t.Errorf("WindowSize = %v, want 1m", cfg.Aggregator.WindowSize)
	}
	if cfg.Aggregator.AllowedLateness != 30*time.Second {
		t.Errorf("AllowedLateness = %v, want 30s", cfg.Aggregator.AllowedLateness)
	}
	if !cfg.Database.Migrate {
		t.Error("Migrate defaults to false; a fresh database would never get a schema")
	}
}

// TestPubSubIsNotRequiredOfReadOnlyServices keeps the query API from failing to
// boot over a transport it never touches.
func TestPubSubIsNotRequiredOfReadOnlyServices(t *testing.T) {
	cfg, err := load(env(map[string]string{
		"ENVIRONMENT":  "prod",
		"API_KEYS":     "[]",
		"DATABASE_URL": "postgres://localhost/fluxgate",
	}), "fluxgate-query-api", Requirements{Auth: true, Database: true})
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.Service != "fluxgate-query-api" {
		t.Errorf("Service = %q", cfg.Service)
	}
}

// TestPubSubGuardsApplyWhenDeclared confirms the production safeguard still
// fires for the services that do publish or subscribe.
func TestPubSubGuardsApplyWhenDeclared(t *testing.T) {
	_, err := load(env(map[string]string{
		"ENVIRONMENT":    "prod",
		"API_KEYS":       "[]",
		"PUBSUB_ENABLED": "false",
	}), "fluxgate-ingest-api", Requirements{Auth: true, PubSub: true})
	if err == nil {
		t.Fatal("a publishing service accepted PUBSUB_ENABLED=false in production")
	}
	if !strings.Contains(err.Error(), "PUBSUB_ENABLED") {
		t.Errorf("error does not mention PUBSUB_ENABLED:\n%v", err)
	}
}

func TestQueryLimitDefaults(t *testing.T) {
	cfg, err := load(env(nil), "fluxgate-query-api", Requirements{})
	if err != nil {
		t.Fatalf("load: %v", err)
	}

	if cfg.Query.DefaultRange != time.Hour {
		t.Errorf("DefaultRange = %v, want 1h", cfg.Query.DefaultRange)
	}
	if cfg.Query.MaxSeries != 500 {
		t.Errorf("MaxSeries = %d, want 500", cfg.Query.MaxSeries)
	}
	if cfg.Query.StreamHeartbeat >= cfg.Query.StreamMaxDuration {
		t.Error("the default heartbeat would never fire before the stream closes")
	}
}

// TestQueryDefaultRangeMustFitTheMaximum: otherwise every request with no range
// would fail its own validation, which is a confusing way to learn about a
// misconfiguration.
func TestQueryDefaultRangeMustFitTheMaximum(t *testing.T) {
	_, err := load(env(map[string]string{
		"QUERY_MAX_RANGE":     "1h",
		"QUERY_DEFAULT_RANGE": "24h",
	}), "fluxgate-query-api", Requirements{})
	if err == nil {
		t.Fatal("a default range wider than the maximum was accepted")
	}
	if !strings.Contains(err.Error(), "QUERY_DEFAULT_RANGE") {
		t.Errorf("error does not mention QUERY_DEFAULT_RANGE:\n%v", err)
	}
}

// TestDeadLetterIndexIsOnOnlyWhereItsSubscriptionExists pins the default to
// the bootstrap. A deployed aggregator that guessed a subscription name would
// spend its life retrying one Terraform never created.
func TestDeadLetterIndexIsOnOnlyWhereItsSubscriptionExists(t *testing.T) {
	requirements := Requirements{Database: true, PubSub: true, Aggregator: true}
	base := map[string]string{
		"ENVIRONMENT":    "dev",
		"DATABASE_URL":   "postgres://localhost/fluxgate",
		"GCP_PROJECT_ID": "p",
	}
	with := func(extra map[string]string) map[string]string {
		merged := map[string]string{}
		for k, v := range base {
			merged[k] = v
		}
		for k, v := range extra {
			merged[k] = v
		}
		return merged
	}

	for name, tc := range map[string]struct {
		vars map[string]string
		want string
	}{
		"deployed, unset":       {nil, ""},
		"deployed, named":       {map[string]string{"PUBSUB_SUBSCRIPTION_DLQ_INDEX": "fluxgate-dev-telemetry-dlq-index"}, "fluxgate-dev-telemetry-dlq-index"},
		"emulator":              {map[string]string{"PUBSUB_EMULATOR_HOST": "localhost:8681"}, "telemetry-dlq-index"},
		"emulator, renamed":     {map[string]string{"PUBSUB_EMULATOR_HOST": "localhost:8681", "PUBSUB_SUBSCRIPTION_DLQ_INDEX": "mine"}, "mine"},
		"emulator, blank value": {map[string]string{"PUBSUB_EMULATOR_HOST": "localhost:8681", "PUBSUB_SUBSCRIPTION_DLQ_INDEX": " "}, "telemetry-dlq-index"},
	} {
		t.Run(name, func(t *testing.T) {
			cfg, err := load(env(with(tc.vars)), "fluxgate-aggregator", requirements)
			if err != nil {
				t.Fatalf("load: %v", err)
			}
			if got := cfg.PubSub.DeadLetterIndexSubscription; got != tc.want {
				t.Errorf("DeadLetterIndexSubscription = %q, want %q", got, tc.want)
			}
		})
	}
}
