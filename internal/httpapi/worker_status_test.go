package httpapi

import (
	"net/http"
	"net/http/httptest"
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
