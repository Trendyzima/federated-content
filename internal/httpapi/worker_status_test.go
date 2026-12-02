package httpapi

import (
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/Trendyzima/federated-content/internal/config"
)

func TestInternalDeadLettersRequiresBackendCredential(t *testing.T) {
	server := &Server{cfg: config.Config{FederationIngressToken: "test-internal-secret"}}
	request := httptest.NewRequest(http.MethodGet, "/internal/v1/dead-letters?kind=delivery", nil)
	recorder := httptest.NewRecorder()

	server.internalDeadLetters(recorder, request)

	if recorder.Code != http.StatusUnauthorized {
		t.Fatalf("expected unauthorized response, got %d: %s", recorder.Code, recorder.Body.String())
	}
}

func TestInternalDeadLettersRequiresConfiguredStore(t *testing.T) {
	server := &Server{cfg: config.Config{FederationIngressToken: "test-internal-secret"}}
	request := httptest.NewRequest(http.MethodGet, "/internal/v1/dead-letters?kind=delivery", nil)
	request.Header.Set("Authorization", "Bearer test-internal-secret")
	recorder := httptest.NewRecorder()

	server.internalDeadLetters(recorder, request)

	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected store-unavailable response, got %d: %s", recorder.Code, recorder.Body.String())
	}
}

func TestInternalWorkerStatusRequiresConfiguredStore(t *testing.T) {
	server := &Server{cfg: config.Config{FederationIngressToken: "test-internal-secret"}}
	request := httptest.NewRequest(http.MethodGet, "/internal/v1/worker-status", nil)
	request.Header.Set("Authorization", "Bearer test-internal-secret")
	recorder := httptest.NewRecorder()

	server.internalWorkerStatus(recorder, request)

	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected store-unavailable response, got %d: %s", recorder.Code, recorder.Body.String())
	}
}


func TestPrivateOpenAPITracksDeadLetterRecoveryRoutes(t *testing.T) {
	spec, err := os.ReadFile("../../docs/internal/openapi/backend-private-v1.yaml")
	if err != nil {
		t.Fatalf("read Federation private OpenAPI contract: %v", err)
	}
	contract := string(spec)
	for _, marker := range []string{
		"/internal/v1/worker-status:",
		"/internal/v1/dead-letters:",
		"/internal/v1/dead-letters/delivery/retry:",
		"/internal/v1/dead-letters/inbox/retry:",
		"dead_letters:",
		"retryFederationDeliveryDeadLetter",
		"retryFederationInboxDeadLetter",
		"permanent_failure",
	} {
		if !strings.Contains(contract, marker) {
			t.Errorf("Federation private OpenAPI contract is missing %q", marker)
		}
	}
	source, err := os.ReadFile("server.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, route := range []string{
		`s.mux.HandleFunc("/internal/v1/dead-letters", s.internalDeadLetters)`,
		`s.mux.HandleFunc("POST /internal/v1/dead-letters/delivery/retry", s.internalDeadLetters)`,
		`s.mux.HandleFunc("POST /internal/v1/dead-letters/inbox/retry", s.internalDeadLetters)`,
	} {
		if !strings.Contains(string(source), route) {
			t.Errorf("Federation recovery handler registration is missing %s", route)
		}
	}
}
