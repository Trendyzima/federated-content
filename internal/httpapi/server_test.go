package httpapi

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Trendyzima/federated-content/internal/backend"
	"github.com/Trendyzima/federated-content/internal/config"
	"github.com/Trendyzima/federated-content/internal/store"
)

func testServer() http.Handler {
	return New(config.Config{
		HTTPAddr: ":8081", PublicBaseURL: "https://federation.testagram.site",
		InstanceDomain: "testagram.site", ServiceActorUsername: "testagram",
		ServiceActorName: "Testagram", ServiceActorSummary: "Test instance",
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func TestInternalWorkerStatusRequiresIngressCredentialAndFailsClosedWithoutStore(t *testing.T) {
	const token = "test-federation-ingress-token-with-at-least-32-characters"
	cfg := config.Config{
		FederationIngressToken: token,
		DeliveryWorkerEnabled:  true,
		InboxWorkerEnabled:     true,
		InboxAcceptEnabled:     true,
	}
	handler := NewWithRuntime(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), nil, nil)

	unauthorized := httptest.NewRecorder()
	handler.ServeHTTP(unauthorized, httptest.NewRequest(http.MethodGet, "/internal/v1/worker-status", nil))
	if unauthorized.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without the Backend ingress bearer, got %d %s", unauthorized.Code, unauthorized.Body.String())
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/internal/v1/worker-status", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when recovery store is unavailable, got %d %s", rec.Code, rec.Body.String())
	}
}

func TestInternalWorkerStatusReportsCountsWhenStoreAvailable(t *testing.T) {
	dsn := os.Getenv("FEDERATION_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("FEDERATION_TEST_DATABASE_URL is not configured")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	state, err := store.Open(ctx, dsn, integrationActorKeyEncryptionKey)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = state.Close() })

	const token = "test-federation-ingress-token-with-at-least-32-characters"
	cfg := config.Config{
		FederationIngressToken: token,
		DeliveryWorkerEnabled:  true,
		InboxWorkerEnabled:     true,
		InboxAcceptEnabled:     true,
	}
	handler := NewWithRuntime(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), state, nil)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/internal/v1/worker-status", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 with Backend ingress bearer and configured store, got %d %s", rec.Code, rec.Body.String())
	}
	for _, expected := range []string{`"delivery_worker":true`, `"inbox_worker":true`, `"inbox_accept":true`, `"dead_letters":`} {
		if !strings.Contains(rec.Body.String(), expected) {
			t.Fatalf("worker status omitted %s: %s", expected, rec.Body.String())
		}
	}
}

func TestHealth(t *testing.T) {
	rec := httptest.NewRecorder()
	testServer().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "ok") {
		t.Fatalf("unexpected health response: %d %s", rec.Code, rec.Body.String())
	}
}

func TestReadinessRemainsDisabledUntilSecureFederationIsImplemented(t *testing.T) {
	rec := httptest.NewRecorder()
	testServer().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "preview_only") {
		t.Fatalf("expected preview-only 503 readiness, got %d %s", rec.Code, rec.Body.String())
	}
}

func TestWebFingerReturnsConfiguredActor(t *testing.T) {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/.well-known/webfinger?resource=acct:testagram@testagram.site", nil)
	testServer().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "https://federation.testagram.site/users/testagram") {
		t.Fatalf("unexpected WebFinger response: %d %s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Content-Type"); !strings.HasPrefix(got, "application/jrd+json") {
		t.Fatalf("expected JRD content type, got %q", got)
	}
}

func TestWebFingerFailsClosedWhenBackendIsUnavailable(t *testing.T) {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/.well-known/webfinger?resource=acct:unknown@testagram.site", nil)
	testServer().ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "federation_identity_unavailable") {
		t.Fatalf("expected fail-closed 503 without Backend identity lookup, got %d %s", rec.Code, rec.Body.String())
	}
}

func TestActorRequiresActivityPubAccept(t *testing.T) {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/users/testagram", nil)
	testServer().ServeHTTP(rec, req)
	if rec.Code != http.StatusNotAcceptable {
		t.Fatalf("expected 406, got %d", rec.Code)
	}
}

func TestActorReturnsActivityPubDocument(t *testing.T) {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/users/testagram", nil)
	req.Header.Set("Accept", "application/activity+json")
	testServer().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "\"type\":\"Application\"") {
		t.Fatalf("unexpected actor response: %d %s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Content-Type"); !strings.HasPrefix(got, activityJSON) {
		t.Fatalf("expected ActivityPub content type, got %q", got)
	}
}

func TestOutboxReturnsEmptyOrderedCollection(t *testing.T) {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/users/testagram/outbox", nil)
	req.Header.Set("Accept", "application/activity+json")
	testServer().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "\"OrderedCollection\"") {
		t.Fatalf("unexpected outbox response: %d %s", rec.Code, rec.Body.String())
	}
}

func TestActivityPubContentTypeValidation(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value string
		want  bool
	}{
		{"activity json", "application/activity+json", true},
		{"activity json with charset", "application/activity+json; charset=utf-8", true},
		{"json-ld activity profile", `application/ld+json; profile="https://www.w3.org/ns/activitystreams"`, true},
		{"case insensitive media type", "Application/Activity+JSON", true},
		{"missing", "", false},
		{"plain json", "application/json", false},
		{"malicious suffix", "application/activity+json-malicious", false},
		{"text", "text/plain", false},
		{"malformed", `application/activity+json; charset="unterminated`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := isActivityPubContentType(tc.value); got != tc.want {
				t.Fatalf("isActivityPubContentType(%q)=%v want=%v", tc.value, got, tc.want)
			}
		})
	}
}

func TestNodeInfoDiscoveryPublishesCanonicalSchemaLink(t *testing.T) {
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/.well-known/nodeinfo", nil)
	testServer().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("NodeInfo discovery status = %d, body=%s", recorder.Code, recorder.Body.String())
	}
	if !strings.HasPrefix(recorder.Header().Get("Content-Type"), "application/json") {
		t.Fatalf("expected JSON content type, got %q", recorder.Header().Get("Content-Type"))
	}
	var document struct {
		Links []struct {
			Rel  string `json:"rel"`
			Href string `json:"href"`
		} `json:"links"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &document); err != nil {
		t.Fatalf("decode NodeInfo discovery: %v", err)
	}
	if len(document.Links) != 1 ||
		document.Links[0].Rel != "http://nodeinfo.diaspora.software/ns/schema/2.1" ||
		document.Links[0].Href != "https://federation.testagram.site/nodeinfo/2.1" {
		t.Fatalf("unexpected NodeInfo discovery links: %+v", document.Links)
	}
	if recorder.Header().Get("Cache-Control") != "public, max-age=3600" {
		t.Fatalf("unexpected discovery cache policy: %q", recorder.Header().Get("Cache-Control"))
	}
}

func TestNodeInfoDocumentIsValidAndDoesNotInventUsageStatistics(t *testing.T) {
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/nodeinfo/2.1", nil)
	testServer().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("NodeInfo document status = %d, body=%s", recorder.Code, recorder.Body.String())
	}
	var document map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &document); err != nil {
		t.Fatalf("decode NodeInfo document: %v", err)
	}
	if document["version"] != "2.1" {
		t.Fatalf("NodeInfo schema version = %v, want 2.1", document["version"])
	}
	software, ok := document["software"].(map[string]any)
	if !ok || software["name"] != "testagram" || software["version"] == "" {
		t.Fatalf("invalid Testagram software identity: %+v", document["software"])
	}
	protocols, ok := document["protocols"].([]any)
	if !ok || len(protocols) != 1 || protocols[0] != "activitypub" {
		t.Fatalf("unexpected supported protocols: %+v", document["protocols"])
	}
	services, ok := document["services"].(map[string]any)
	if !ok {
		t.Fatalf("missing NodeInfo services: %+v", document["services"])
	}
	for _, direction := range []string{"inbound", "outbound"} {
		if entries, ok := services[direction].([]any); !ok || len(entries) != 0 {
			t.Fatalf("services.%s must be an empty array until implemented: %+v", direction, services[direction])
		}
	}
	if document["openRegistrations"] != false {
		t.Fatalf("unverified public registration must not be advertised as open: %v", document["openRegistrations"])
	}
	usage, ok := document["usage"].(map[string]any)
	if !ok {
		t.Fatalf("missing usage object: %+v", document["usage"])
	}
	users, ok := usage["users"].(map[string]any)
	if !ok || len(users) != 0 {
		t.Fatalf("user statistics must remain undisclosed rather than fabricated: %+v", usage["users"])
	}
	if _, ok := document["metadata"].(map[string]any); !ok {
		t.Fatalf("missing metadata object: %+v", document["metadata"])
	}
}

func TestInboxFailsClosed(t *testing.T) {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/users/testagram/inbox", strings.NewReader("{}"))
	testServer().ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "inbox_unavailable") ||
		!strings.Contains(rec.Body.String(), "acceptance is disabled") {
		t.Fatalf("expected fail-closed 503 while public inbox acceptance is disabled, got %d %s", rec.Code, rec.Body.String())
	}
}

func TestFollowersRequiresActivityPubAccept(t *testing.T) {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/users/alice/followers", nil)
	testServer().ServeHTTP(rec, req)
	if rec.Code != http.StatusNotAcceptable {
		t.Fatalf("expected 406 for non-ActivityPub followers request, got %d %s", rec.Code, rec.Body.String())
	}
}

func TestFollowersFailClosedWithoutDurableRuntime(t *testing.T) {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/users/alice/followers", nil)
	req.Header.Set("Accept", activityJSON)
	testServer().ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "followers_unavailable") {
		t.Fatalf("expected fail-closed 503 without durable Federation runtime, got %d %s", rec.Code, rec.Body.String())
	}
}

func TestObjectRequiresActivityPubAccept(t *testing.T) {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/objects/123e4567-e89b-42d3-a456-426614174001", nil)
	testServer().ServeHTTP(rec, req)
	if rec.Code != http.StatusNotAcceptable {
		t.Fatalf("expected 406 for non-ActivityPub object request, got %d %s", rec.Code, rec.Body.String())
	}
}

func TestObjectFailsClosedWithoutBackend(t *testing.T) {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/objects/123e4567-e89b-42d3-a456-426614174001", nil)
	req.Header.Set("Accept", activityJSON)
	testServer().ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "object_unavailable") {
		t.Fatalf("expected fail-closed 503 without Backend object resolver, got %d %s", rec.Code, rec.Body.String())
	}
}

func TestObjectReturnsCanonicalBackendNote(t *testing.T) {
	const token = "test-federation-service-token-which-is-long-enough"
	postID := "123e4567-e89b-42d3-a456-426614174001"
	backendServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/internal/v1/federation/objects/"+postID || r.Method != http.MethodGet {
			t.Errorf("unexpected Backend request: %s %s", r.Method, r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"data":{"id":"https://federation.testagram.site/objects/123e4567-e89b-42d3-a456-426614174001","type":"Note","content":"hello"},"error":null}`))
	}))
	defer backendServer.Close()
	client, err := backend.New(backendServer.URL, token, backendServer.Client())
	if err != nil {
		t.Fatal(err)
	}
	handler := NewWithRuntime(config.Config{PublicBaseURL: "https://federation.testagram.site"}, slog.New(slog.NewTextHandler(io.Discard, nil)), nil, client)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/objects/"+postID, nil)
	req.Header.Set("Accept", activityJSON)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "\"type\":\"Note\"") {
		t.Fatalf("unexpected canonical object response: %d %s", rec.Code, rec.Body.String())
	}
	if !strings.HasPrefix(rec.Header().Get("Content-Type"), activityJSON) {
		t.Fatalf("expected ActivityPub content type, got %q", rec.Header().Get("Content-Type"))
	}
}

func TestSupportedInboxActivityTypeIsLimitedToImplementedProjections(t *testing.T) {
	for _, activityType := range []string{"Follow", "Undo", "Create", "Update", "Delete"} {
		if !supportedInboxActivityType(activityType) {
			t.Errorf("implemented inbound activity %q was rejected", activityType)
		}
	}
	for _, activityType := range []string{"Like", "Announce", "Accept", "Reject", "Block"} {
		if supportedInboxActivityType(activityType) {
			t.Errorf("unimplemented inbound activity %q was accepted", activityType)
		}
	}
}

func TestBackendATProtoFeedRequiresFederationIngressCredential(t *testing.T) {
	cfg := config.Config{
		HTTPAddr: ":8081", PublicBaseURL: "https://federation.testagram.site",
		InstanceDomain: "testagram.site", ServiceActorUsername: "testagram",
		FederationIngressToken: "a-long-test-only-backend-to-federation-token",
	}
	handler := New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	req := httptest.NewRequest(http.MethodPost, "/internal/v1/atproto/feed", strings.NewReader(`{"actor_dids":["did:plc:222222222222222222222222"]}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Body.String(), "internal_auth_required") {
		t.Fatalf("unauthenticated Backend feed request was not rejected: %d %s", rec.Code, rec.Body.String())
	}
}

func TestBackendATProtoFeedRejectsDuplicateOrMalformedDIDs(t *testing.T) {
	cfg := config.Config{
		HTTPAddr: ":8081", PublicBaseURL: "https://federation.testagram.site",
		InstanceDomain: "testagram.site", ServiceActorUsername: "testagram",
		FederationIngressToken: "a-long-test-only-backend-to-federation-token",
	}
	handler := New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	for _, body := range []string{
		`{"actor_dids":["did:plc:222222222222222222222222","did:plc:222222222222222222222222"]}`,
		`{"actor_dids":["https://evil.example"]}`,
	} {
		req := httptest.NewRequest(http.MethodPost, "/internal/v1/atproto/feed", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+cfg.FederationIngressToken)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("invalid actor list accepted: %d %s", rec.Code, rec.Body.String())
		}
	}
}
func TestInboxRejectsAcceptanceWhenWorkersAreNotEnabled(t *testing.T) {
	cfg := config.Config{
		HTTPAddr: ":8081", PublicBaseURL: "https://federation.testagram.site",
		InstanceDomain: "testagram.site", ServiceActorUsername: "testagram",
		InboxAcceptEnabled: true, InboxWorkerEnabled: true, DeliveryWorkerEnabled: false,
	}
	handler := New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/users/alice/inbox", strings.NewReader("{}"))
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "inbox_unavailable") {
		t.Fatalf("expected fail-closed 503 without the delivery worker, got %d %s", rec.Code, rec.Body.String())
	}
}
