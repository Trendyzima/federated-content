package config

import (
	"strings"
	"testing"
)

func setValidEnvironment(t *testing.T) {
	t.Helper()
	t.Setenv("APP_ENV", "development")
	t.Setenv("HTTP_ADDR", ":8081")
	t.Setenv("PUBLIC_BASE_URL", "https://testagram.site")
	t.Setenv("INSTANCE_DOMAIN", "testagram.site")
	t.Setenv("SERVICE_ACTOR_USERNAME", "Testagram")
	t.Setenv("FEDERATION_DELIVERY_WORKER_ENABLED", "")
	t.Setenv("FEDERATION_OUTBOX_POLLER_ENABLED", "")
	t.Setenv("FEDERATION_INBOX_WORKER_ENABLED", "")
	t.Setenv("FEDERATION_INBOX_ACCEPT_ENABLED", "")
	t.Setenv("FEDERATION_DATABASE_URL", "")
	t.Setenv("FEDERATION_ACTOR_KEY_ENCRYPTION_KEY", "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=")
	t.Setenv("BACKEND_INTERNAL_URL", "")
	t.Setenv("BACKEND_INTERNAL_TOKEN", "")
}

func TestLoadDefaultsAndNormalizesActorName(t *testing.T) {
	setValidEnvironment(t)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.ServiceActorUsername != "testagram" {
		t.Fatalf("expected normalized username, got %q", cfg.ServiceActorUsername)
	}
}

func TestDeliveryWorkerIsOptIn(t *testing.T) {
	setValidEnvironment(t)
	t.Setenv("FEDERATION_DELIVERY_WORKER_ENABLED", "")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DeliveryWorkerEnabled {
		t.Fatal("delivery worker must remain disabled by default")
	}
	t.Setenv("FEDERATION_DELIVERY_WORKER_ENABLED", "true")
	cfg, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.DeliveryWorkerEnabled {
		t.Fatal("explicitly enabled delivery worker was not enabled")
	}
}

func TestDeliveryWorkerRejectsMalformedEnableFlag(t *testing.T) {
	setValidEnvironment(t)
	t.Setenv("FEDERATION_DELIVERY_WORKER_ENABLED", "sometimes")
	if _, err := Load(); err == nil {
		t.Fatal("expected malformed worker flag to be rejected")
	}
}

func TestProductionRejectsHTTPBaseURL(t *testing.T) {
	setValidEnvironment(t)
	t.Setenv("APP_ENV", "production")
	t.Setenv("PUBLIC_BASE_URL", "http://testagram.site")
	_, err := Load()
	if err == nil || !strings.Contains(err.Error(), "HTTPS") {
		t.Fatalf("expected HTTPS validation error, got %v", err)
	}
}

func TestLoadRejectsMalformedActorUsername(t *testing.T) {
	setValidEnvironment(t)
	t.Setenv("SERVICE_ACTOR_USERNAME", "bad@handle")
	_, err := Load()
	if err == nil {
		t.Fatal("expected invalid username error")
	}
}

func TestLoadRejectsPublicURLWithQueryOrFragment(t *testing.T) {
	for _, rawURL := range []string{
		"https://testagram.site?redirect=https://evil.example",
		"https://testagram.site#fragment",
		"https://user:password@federation.testagram.site",
	} {
		t.Run(rawURL, func(t *testing.T) {
			setValidEnvironment(t)
			t.Setenv("PUBLIC_BASE_URL", rawURL)
			if _, err := Load(); err == nil {
				t.Fatalf("expected invalid public URL %q to be rejected", rawURL)
			}
		})
	}
}

func TestLoadRejectsUnrelatedFederationHost(t *testing.T) {
	setValidEnvironment(t)
	t.Setenv("PUBLIC_BASE_URL", "https://federation.attacker.example")
	if _, err := Load(); err == nil {
		t.Fatal("expected public host outside INSTANCE_DOMAIN to be rejected")
	}
}

func TestLoadDefaultsToCanonicalApex(t *testing.T) {
	setValidEnvironment(t)
	t.Setenv("PUBLIC_BASE_URL", "")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PublicBaseURL != "https://testagram.site" {
		t.Fatalf("canonical public origin = %q, want https://testagram.site", cfg.PublicBaseURL)
	}
}

func TestLoadAllowsFederationSubdomain(t *testing.T) {
	setValidEnvironment(t)
	t.Setenv("PUBLIC_BASE_URL", "https://federation.testagram.site")
	if _, err := Load(); err != nil {
		t.Fatalf("expected federation subdomain to be allowed, got %v", err)
	}
}

func TestLoadRejectsNonDevelopmentHTTP(t *testing.T) {
	setValidEnvironment(t)
	t.Setenv("APP_ENV", "staging")
	t.Setenv("PUBLIC_BASE_URL", "http://testagram.site")
	if _, err := Load(); err == nil {
		t.Fatal("expected HTTP outside development/test to be rejected")
	}
}

func TestLoadRejectsPathLikeActorUsernames(t *testing.T) {
	for _, username := range []string{"../admin", "bad/handle", "bad\\handle", "bad handle", "..", ".", "name?x=1"} {
		t.Run(username, func(t *testing.T) {
			setValidEnvironment(t)
			t.Setenv("SERVICE_ACTOR_USERNAME", username)
			if _, err := Load(); err == nil {
				t.Fatalf("expected invalid username %q to be rejected", username)
			}
		})
	}
}

func TestInboxWorkerIsOptIn(t *testing.T) {
	setValidEnvironment(t)
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.InboxWorkerEnabled {
		t.Fatal("signed inbox worker must remain disabled by default")
	}
}

func TestInboxWorkerRequiresDeliveryAndStorage(t *testing.T) {
	setValidEnvironment(t)
	t.Setenv("FEDERATION_INBOX_WORKER_ENABLED", "true")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "FEDERATION_DELIVERY_WORKER_ENABLED") {
		t.Fatalf("expected delivery worker dependency error, got %v", err)
	}
	t.Setenv("FEDERATION_DELIVERY_WORKER_ENABLED", "true")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "FEDERATION_DATABASE_URL") {
		t.Fatalf("expected Federation database dependency error, got %v", err)
	}
}

func TestInboxWorkerRequiresPrivateBackendIntegration(t *testing.T) {
	setValidEnvironment(t)
	t.Setenv("FEDERATION_INBOX_WORKER_ENABLED", "true")
	t.Setenv("FEDERATION_DELIVERY_WORKER_ENABLED", "true")
	t.Setenv("FEDERATION_DATABASE_URL", "postgresql://test:test@localhost/federation?sslmode=disable")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "private Backend integration") {
		t.Fatalf("expected private Backend dependency error, got %v", err)
	}
}

func TestInboxWorkerRejectsMalformedEnableFlag(t *testing.T) {
	setValidEnvironment(t)
	t.Setenv("FEDERATION_INBOX_WORKER_ENABLED", "sometimes")
	if _, err := Load(); err == nil {
		t.Fatal("expected malformed inbox worker flag to be rejected")
	}
}

func TestPrivateBackendAliasAcceptsCanonicalProductionNetworkAddress(t *testing.T) {
	setValidEnvironment(t)
	t.Setenv("APP_ENV", "production")
	t.Setenv("BACKEND_INTERNAL_URL", "http://testagram-backend-api:8082")
	t.Setenv("BACKEND_INTERNAL_TOKEN", "ci-private-backend-token-that-is-long-enough")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("canonical private Backend alias should be accepted: %v", err)
	}
	if cfg.BackendInternalURL != "http://testagram-backend-api:8082" {
		t.Fatalf("Backend internal URL = %q", cfg.BackendInternalURL)
	}
}

func TestPrivateBackendAliasRejectsUnknownPlainHTTPHost(t *testing.T) {
	setValidEnvironment(t)
	t.Setenv("APP_ENV", "production")
	t.Setenv("BACKEND_INTERNAL_URL", "http://untrusted-api:8082")
	t.Setenv("BACKEND_INTERNAL_TOKEN", "ci-private-backend-token-that-is-long-enough")
	if _, err := Load(); err == nil {
		t.Fatal("unknown plain-HTTP Backend host must remain rejected")
	}
}

func TestInboxWorkerAcceptsCompletePrivateRuntimeConfig(t *testing.T) {
	setValidEnvironment(t)
	t.Setenv("FEDERATION_INBOX_WORKER_ENABLED", "true")
	t.Setenv("FEDERATION_DELIVERY_WORKER_ENABLED", "true")
	t.Setenv("FEDERATION_DATABASE_URL", "postgresql://test:test@localhost/federation?sslmode=disable")
	t.Setenv("BACKEND_INTERNAL_URL", "https://api.testagram.site")
	t.Setenv("BACKEND_INTERNAL_TOKEN", "ci-private-backend-token-that-is-long-enough")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.InboxWorkerEnabled || !cfg.DeliveryWorkerEnabled {
		t.Fatal("complete inbox runtime config was not enabled")
	}
}

func TestInboxAcceptanceIsOptIn(t *testing.T) {
	setValidEnvironment(t)
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.InboxAcceptEnabled {
		t.Fatal("public inbox acceptance must remain disabled by default")
	}
}

func TestInboxAcceptanceRequiresTheDurableInboxWorker(t *testing.T) {
	setValidEnvironment(t)
	t.Setenv("FEDERATION_INBOX_ACCEPT_ENABLED", "true")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "FEDERATION_INBOX_WORKER_ENABLED") {
		t.Fatalf("expected inbox acceptance to require its durable worker, got %v", err)
	}
}

func TestInboxAcceptanceRejectsMalformedFlag(t *testing.T) {
	setValidEnvironment(t)
	t.Setenv("FEDERATION_INBOX_ACCEPT_ENABLED", "sometimes")
	if _, err := Load(); err == nil {
		t.Fatal("expected malformed inbox acceptance flag to be rejected")
	}
}

func TestInboxAcceptanceRequiresCompleteRuntime(t *testing.T) {
	setValidEnvironment(t)
	t.Setenv("FEDERATION_INBOX_ACCEPT_ENABLED", "true")
	t.Setenv("FEDERATION_INBOX_WORKER_ENABLED", "true")
	t.Setenv("FEDERATION_DELIVERY_WORKER_ENABLED", "true")
	t.Setenv("FEDERATION_DATABASE_URL", "postgresql://test:test@localhost/federation?sslmode=disable")
	t.Setenv("BACKEND_INTERNAL_URL", "https://api.testagram.site")
	t.Setenv("BACKEND_INTERNAL_TOKEN", "ci-private-backend-token-that-is-long-enough")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.InboxAcceptEnabled || !cfg.InboxWorkerEnabled || !cfg.DeliveryWorkerEnabled {
		t.Fatal("complete inbound federation runtime was not enabled")
	}
}

func TestFederationDatabaseRequiresValidActorKeyEncryptionKey(t *testing.T) {
	t.Run("missing", func(t *testing.T) {
		setValidEnvironment(t)
		t.Setenv("FEDERATION_DATABASE_URL", "postgresql://test:test@localhost/federation?sslmode=disable")
		t.Setenv("FEDERATION_ACTOR_KEY_ENCRYPTION_KEY", "")
		if _, err := Load(); err == nil || !strings.Contains(err.Error(), "FEDERATION_ACTOR_KEY_ENCRYPTION_KEY") {
			t.Fatalf("expected missing actor encryption key to fail closed, got %v", err)
		}
	})
	t.Run("malformed", func(t *testing.T) {
		setValidEnvironment(t)
		t.Setenv("FEDERATION_DATABASE_URL", "postgresql://test:test@localhost/federation?sslmode=disable")
		t.Setenv("FEDERATION_ACTOR_KEY_ENCRYPTION_KEY", "not-base64")
		if _, err := Load(); err == nil || !strings.Contains(err.Error(), "32-byte") {
			t.Fatalf("expected malformed actor encryption key to fail closed, got %v", err)
		}
	})
	t.Run("valid", func(t *testing.T) {
		setValidEnvironment(t)
		t.Setenv("FEDERATION_DATABASE_URL", "postgresql://test:test@localhost/federation?sslmode=disable")
		if _, err := Load(); err != nil {
			t.Fatalf("valid actor encryption key rejected: %v", err)
		}
	})
}
