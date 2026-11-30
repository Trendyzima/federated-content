package backend

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestReadyUsesPrivateFederationReadinessContract(t *testing.T) {
	const token = "test-federation-service-token-which-is-long-enough"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Testagram-API-Version") != "1" || r.Header.Get("X-Request-ID") == "" {
			t.Errorf("missing API version/request ID headers")
		}
		if r.URL.Path != "/internal/v1/federation/readyz" {
			t.Errorf("readiness path=%q", r.URL.Path)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer "+token {
			t.Errorf("authorization=%q", got)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client, err := New(server.URL, token, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Ready(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestReadyRejectsUnavailablePrivateBackend(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"FEDERATION_PUBLISHER_UNAVAILABLE"}`))
	}))
	defer server.Close()

	client, err := New(server.URL, strings.Repeat("t", 40), server.Client())
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Ready(context.Background()); err == nil {
		t.Fatal("unavailable private Backend was reported ready")
	} else if !strings.Contains(err.Error(), "FEDERATION_PUBLISHER_UNAVAILABLE") {
		t.Fatalf("readiness error omitted safe Backend diagnostic: %v", err)
	}
}

func TestResolveActorRequiresFreshAPIEnvelopeAndMatchingHandle(t *testing.T) {
	const token = "test-federation-service-token-which-is-long-enough"
	t.Run("valid envelope", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/internal/v1/federation/actors/alice" {
				t.Errorf("actor lookup path=%q", r.URL.Path)
			}
			if r.Header.Get("Authorization") != "Bearer "+token || r.Header.Get("X-Testagram-API-Version") != "1" || r.Header.Get("X-Request-ID") == "" {
				t.Errorf("private actor request headers are incomplete")
			}
			_, _ = w.Write([]byte(`{"ok":true,"data":{"user_id":"user_123","handle":"alice","display_name":"Alice","summary":"Hello","federation_enabled":true},"error":null}`))
		}))
		defer server.Close()
		client, err := New(server.URL, token, server.Client())
		if err != nil {
			t.Fatal(err)
		}
		actor, err := client.ResolveActor(context.Background(), "Alice")
		if err != nil {
			t.Fatal(err)
		}
		if actor.UserID != "user_123" || actor.Handle != "alice" || !actor.FederationEnabled {
			t.Fatalf("unexpected actor profile: %+v", actor)
		}
	})
	t.Run("bare profile is rejected", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"user_id":"user_123","handle":"alice","federation_enabled":true}`))
		}))
		defer server.Close()
		client, err := New(server.URL, token, server.Client())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.ResolveActor(context.Background(), "alice"); err == nil {
			t.Fatal("bare profile response must not satisfy the Fresh API envelope contract")
		}
	})
	t.Run("mismatched handle is rejected", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"ok":true,"data":{"user_id":"user_123","handle":"mallory","federation_enabled":true},"error":null}`))
		}))
		defer server.Close()
		client, err := New(server.URL, token, server.Client())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.ResolveActor(context.Background(), "alice"); err == nil {
			t.Fatal("actor handle mismatch must be rejected")
		}
	})
}

func TestRemoteFollowUsesBackendCanonicalAuthority(t *testing.T) {
	const token = "test-federation-service-token-which-is-long-enough"
	actorURI := "https://remote.example/users/bob"
	followID := "https://remote.example/activities/follow-1"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/internal/v1/federation/remote-follows" {
			t.Errorf("method/path = %s %s", r.Method, r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer "+token || r.Header.Get("X-Testagram-API-Version") != "1" || r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("private follow request headers are incomplete")
		}
		var input map[string]string
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			t.Error(err)
		}
		if input["local_user_id"] != "123e4567-e89b-12d3-a456-426614174000" || input["remote_actor_uri"] != actorURI || input["activity_id"] != followID {
			t.Errorf("remote follow request body = %#v", input)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"data":{"status":"accepted"},"error":null,"request_id":"test"}`))
	}))
	defer server.Close()
	client, err := New(server.URL, token, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	if err := client.AcceptRemoteFollow(context.Background(), "123e4567-e89b-12d3-a456-426614174000", actorURI, followID); err != nil {
		t.Fatal(err)
	}
}

func TestRemoteFollowMapsBackendRejectionToPermanentError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer server.Close()
	client, err := New(server.URL, strings.Repeat("t", 40), server.Client())
	if err != nil {
		t.Fatal(err)
	}
	err = client.AcceptRemoteFollow(context.Background(), "123e4567-e89b-12d3-a456-426614174000", "https://remote.example/users/bob", "https://remote.example/activities/follow-1")
	if !errors.Is(err, ErrRemoteFollowNotAuthorized) {
		t.Fatalf("error = %v, want ErrRemoteFollowNotAuthorized", err)
	}
}

func TestRemoteUnfollowCallsBackendBeforeLocalRoutingRemoval(t *testing.T) {
	const token = "test-federation-service-token-which-is-long-enough"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/internal/v1/federation/remote-follows/undo" {
			t.Errorf("method/path = %s %s", r.Method, r.URL.Path)
		}
		var input map[string]string
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			t.Error(err)
		}
		if input["follow_activity_id"] != "https://remote.example/activities/follow-1" {
			t.Errorf("Undo did not carry original Follow ID: %#v", input)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"data":{"removed":true},"error":null,"request_id":"test"}`))
	}))
	defer server.Close()
	client, err := New(server.URL, token, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	if err := client.RemoveRemoteFollow(context.Background(), "123e4567-e89b-12d3-a456-426614174000", "https://remote.example/users/bob", "https://remote.example/activities/undo-1", "https://remote.example/activities/follow-1"); err != nil {
		t.Fatal(err)
	}
}

func TestGetPublicObjectUsesPrivateBackendContract(t *testing.T) {
	const token = "test-federation-service-token-which-is-long-enough"
	postID := "123e4567-e89b-42d3-a456-426614174001"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/internal/v1/federation/objects/"+postID {
			t.Errorf("method/path = %s %s", r.Method, r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer "+token || r.Header.Get("X-Testagram-API-Version") != "1" {
			t.Errorf("private object request headers are incomplete")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"data":{"id":"https://federation.testagram.site/objects/123e4567-e89b-42d3-a456-426614174001","type":"Note","content":"hello"},"error":null}`))
	}))
	defer server.Close()
	client, err := New(server.URL, token, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	object, err := client.GetPublicObject(context.Background(), postID)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(object, &decoded); err != nil || decoded["type"] != "Note" {
		t.Fatalf("invalid public ActivityPub object: %s (%v)", object, err)
	}
}

func TestGetPublicObjectMapsBackendNotFound(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()
	client, err := New(server.URL, strings.Repeat("t", 40), server.Client())
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.GetPublicObject(context.Background(), "123e4567-e89b-42d3-a456-426614174001")
	if !errors.Is(err, ErrObjectNotFound) {
		t.Fatalf("error = %v, want ErrObjectNotFound", err)
	}
}

func TestGetPublicObjectRejectsNonCanonicalPostIDs(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Fatal("invalid post ID reached Backend")
	}))
	defer server.Close()

	client, err := New(server.URL, strings.Repeat("t", 40), server.Client())
	if err != nil {
		t.Fatal(err)
	}
	for _, postID := range []string{
		"123e4567-e89b-42d3-a456-426614174001suffix",
		"123e4567-e89b-42d3-a456-426614174001/../../private",
		"123e4567-e89b-42d3-a456-42661417400",
		"not-a-uuid",
	} {
		if _, err := client.GetPublicObject(context.Background(), postID); err == nil {
			t.Errorf("GetPublicObject(%q) accepted a non-canonical ID", postID)
		}
	}
}

func TestResolveActorMapsCanonicalFederationOptOutToNotFound(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"ok":true,"data":{"user_id":"user_123","handle":"alice","federation_enabled":false},"error":null}`))
	}))
	defer server.Close()
	client, err := New(server.URL, strings.Repeat("t", 40), server.Client())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.ResolveActorByID(context.Background(), "user_123"); !errors.Is(err, ErrActorNotFound) {
		t.Fatalf("disabled actor error = %v, want ErrActorNotFound", err)
	}
}
