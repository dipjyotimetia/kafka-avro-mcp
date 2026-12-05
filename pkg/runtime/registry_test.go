package runtime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/twmb/franz-go/pkg/sr"
)

// fakeLookup serves POST /subjects/{subject} with the given status and body
// and counts the lookups it receives.
func fakeLookup(t *testing.T, status int, body map[string]any) (*sr.Client, *atomic.Int32) {
	t.Helper()
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/subjects/orders-value" {
			t.Errorf("unexpected registry call %s %s", r.Method, r.URL.Path)
		}
		calls.Add(1)
		w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(body)
	}))
	t.Cleanup(server.Close)
	client, err := sr.NewClient(sr.URLs(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	return client, &calls
}

func TestRegistryResolverCachesTheLookedUpID(t *testing.T) {
	client, calls := fakeLookup(t, http.StatusOK, map[string]any{"subject": "orders-value", "version": 3, "id": 42, "schema": `"string"`})
	resolver := &RegistryResolver{Client: client}
	for range 3 {
		id, err := resolver.Resolve(context.Background(), "orders-value", []byte(`"string"`))
		if err != nil || id != 42 {
			t.Fatalf("Resolve() = %d, %v; want 42", id, err)
		}
	}
	if got := calls.Load(); got != 1 {
		t.Errorf("registry looked up %d times, want 1 (cached after the first)", got)
	}
}

func TestRegistryResolverDistinguishesUnregisteredFromLookupFailure(t *testing.T) {
	client, _ := fakeLookup(t, http.StatusNotFound, map[string]any{"error_code": 40403, "message": "Schema not found"})
	_, err := (&RegistryResolver{Client: client}).Resolve(context.Background(), "orders-value", []byte(`"string"`))
	if err == nil || !strings.Contains(err.Error(), "not registered") {
		t.Errorf("40403: error = %v, want \"not registered\"", err)
	}

	client, calls := fakeLookup(t, http.StatusUnauthorized, map[string]any{"error_code": 40101, "message": "Unauthorized"})
	resolver := &RegistryResolver{Client: client}
	_, err = resolver.Resolve(context.Background(), "orders-value", []byte(`"string"`))
	if err == nil || strings.Contains(err.Error(), "not registered") {
		t.Errorf("401: error = %v, want a lookup failure not reported as unregistered", err)
	}
	// A failure must not be cached: the next call asks again.
	_, _ = resolver.Resolve(context.Background(), "orders-value", []byte(`"string"`))
	if got := calls.Load(); got != 2 {
		t.Errorf("registry looked up %d times after two failures, want 2", got)
	}

	if _, err := (&RegistryResolver{}).Resolve(context.Background(), "orders-value", nil); err == nil {
		t.Error("Resolve() succeeded without a client")
	}
}

func TestNewRegistryClientFallsBackToEnvironment(t *testing.T) {
	t.Setenv("SCHEMA_REGISTRY_URL", "")
	t.Setenv("SCHEMA_REGISTRY_USER", "")
	t.Setenv("SCHEMA_REGISTRY_PASSWORD", "")
	if client, err := NewRegistryClient("", ""); client != nil || err != nil {
		t.Fatalf("no URL anywhere = %v, %v; want a nil client and no error", client, err)
	}

	var user, password string
	var authed bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, password, authed = r.BasicAuth()
		w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
		_ = json.NewEncoder(w).Encode([]string{})
	}))
	t.Cleanup(server.Close)
	t.Setenv("SCHEMA_REGISTRY_URL", server.URL)
	t.Setenv("SCHEMA_REGISTRY_USER", "svc")
	t.Setenv("SCHEMA_REGISTRY_PASSWORD", "secret")
	client, err := NewRegistryClient("", "")
	if err != nil || client == nil {
		t.Fatalf("NewRegistryClient() = %v, %v", client, err)
	}
	if _, err := client.Subjects(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !authed || user != "svc" || password != "secret" {
		t.Errorf("basic auth = %q/%q (%v), want the environment's credentials", user, password, authed)
	}
}
