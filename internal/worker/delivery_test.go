package worker

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Trendyzima/federated-content/internal/activitypub"
	"github.com/Trendyzima/federated-content/internal/backend"
	"github.com/Trendyzima/federated-content/internal/store"
)

type fakeDeliveryEligibility struct {
	profile backend.ActorProfile
	err     error
	calls   int
}

func (f *fakeDeliveryEligibility) ResolveActorByID(context.Context, string) (backend.ActorProfile, error) {
	f.calls++
	return f.profile, f.err
}

type fakeDeliveryStore struct {
	deliveries []store.Delivery
	actor      store.Actor
	acked      []int64
	failed     []struct {
		id        int64
		permanent bool
		reason    string
	}
}

func (f *fakeDeliveryStore) ClaimDeliveries(context.Context, int, time.Duration) ([]store.Delivery, error) {
	items := f.deliveries
	f.deliveries = nil
	return items, nil
}
func (f *fakeDeliveryStore) ActorByURI(context.Context, string) (store.Actor, error) {
	return f.actor, nil
}
func (f *fakeDeliveryStore) AckDelivery(_ context.Context, id int64, _ string) error {
	f.acked = append(f.acked, id)
	return nil
}
func (f *fakeDeliveryStore) FailDelivery(_ context.Context, id int64, _ string, reason string, permanent bool) error {
	f.failed = append(f.failed, struct {
		id        int64
		permanent bool
		reason    string
	}{id: id, permanent: permanent, reason: reason})
	return nil
}

type deliveryKeyResolver struct{ key activitypub.PublicKey }

func (r deliveryKeyResolver) Resolve(context.Context, string) (activitypub.PublicKey, error) {
	return r.key, nil
}

func newDeliveryFixture(t *testing.T, responseStatus int) (*fakeDeliveryStore, *httptest.Server, *DeliveryWorker, *fakeDeliveryEligibility) {
	t.Helper()
	private, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	actorURI := "https://federation.testagram.site/users/alice"
	keyID := actorURI + "#main-key"
	privatePEM := string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(private)}))
	publicDER, err := x509.MarshalPKIXPublicKey(&private.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	publicPEM := string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: publicDER}))
	body, _ := json.Marshal(map[string]any{"id": actorURI + "/activities/1", "type": "Create", "actor": actorURI})
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		payload, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read delivery body: %v", err)
			return
		}
		date, err := http.ParseTime(r.Header.Get("Date"))
		if err != nil {
			t.Errorf("invalid signed Date: %v", err)
			return
		}
		verified, err := activitypub.VerifyRequest(r.Context(), r, payload, deliveryKeyResolver{
			key: activitypub.PublicKey{ID: keyID, Owner: actorURI, PEM: publicPEM},
		}, date)
		if err != nil || verified.ID != keyID {
			t.Errorf("outbound signature did not verify: key=%#v err=%v", verified, err)
			return
		}
		if r.Header.Get("Content-Type") != "application/activity+json" {
			t.Errorf("Content-Type=%q", r.Header.Get("Content-Type"))
		}
		w.WriteHeader(responseStatus)
	}))
	t.Cleanup(server.Close)
	state := &fakeDeliveryStore{
		actor: store.Actor{UserID: "user_1", Username: "alice", ActorURI: actorURI, PublicKeyID: keyID, PrivateKeyPEM: privatePEM},
		deliveries: []store.Delivery{{
			ID: 7, ActivityID: actorURI + "/activities/1", ActorURI: actorURI,
			InboxURL: server.URL + "/inbox", Attempts: 0, LeaseToken: "lease-token", Payload: body,
		}},
	}
	client := server.Client()
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	eligibility := &fakeDeliveryEligibility{profile: backend.ActorProfile{UserID: "user_1", Handle: "alice", FederationEnabled: true}}
	worker, err := NewDeliveryWorker(state, eligibility, client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return state, server, worker, eligibility
}

func TestDeliveryWorkerSignsAndAcknowledgesSuccessfulDelivery(t *testing.T) {
	state, _, worker, eligibility := newDeliveryFixture(t, http.StatusAccepted)
	count, err := worker.ProcessBatch(context.Background())
	if count != 1 || err != nil {
		t.Fatalf("ProcessBatch count=%d err=%v", count, err)
	}
	if len(state.acked) != 1 || state.acked[0] != 7 || len(state.failed) != 0 {
		t.Fatalf("unexpected delivery state: acked=%v failed=%v", state.acked, state.failed)
	}
	if eligibility.calls != 1 {
		t.Fatalf("Backend eligibility was checked %d times, want once before delivery", eligibility.calls)
	}
}

func TestDeliveryWorkerRetriesTemporaryFailuresAndDeadLettersPermanentFailures(t *testing.T) {
	for _, tc := range []struct {
		name      string
		status    int
		permanent bool
	}{
		{name: "server error retries", status: http.StatusServiceUnavailable, permanent: false},
		{name: "rate limit retries", status: http.StatusTooManyRequests, permanent: false},
		{name: "redirect dead letters", status: http.StatusFound, permanent: true},
		{name: "gone inbox dead letters", status: http.StatusGone, permanent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state, _, worker, _ := newDeliveryFixture(t, tc.status)
			count, err := worker.ProcessBatch(context.Background())
			if count != 1 || err == nil {
				t.Fatalf("ProcessBatch count=%d err=%v", count, err)
			}
			if len(state.acked) != 0 || len(state.failed) != 1 || state.failed[0].permanent != tc.permanent {
				t.Fatalf("unexpected retry/dead-letter state: acked=%v failed=%+v", state.acked, state.failed)
			}
		})
	}
}

func TestDeliveryWorkerDeadLettersQueuedActivityAfterBackendOptOut(t *testing.T) {
	state, _, worker, eligibility := newDeliveryFixture(t, http.StatusAccepted)
	eligibility.profile.FederationEnabled = false
	count, err := worker.ProcessBatch(context.Background())
	if count != 1 || err == nil {
		t.Fatalf("ProcessBatch count=%d err=%v, want ineligible delivery failure", count, err)
	}
	if len(state.acked) != 0 || len(state.failed) != 1 || !state.failed[0].permanent {
		t.Fatalf("opted-out actor's queued delivery was not stopped permanently: acked=%v failed=%+v", state.acked, state.failed)
	}
}

func TestDeliveryWorkerRetriesWhenBackendEligibilityCannotBeChecked(t *testing.T) {
	state, _, worker, eligibility := newDeliveryFixture(t, http.StatusAccepted)
	eligibility.err = errors.New("Backend temporarily unavailable")
	count, err := worker.ProcessBatch(context.Background())
	if count != 1 || err == nil {
		t.Fatalf("ProcessBatch count=%d err=%v, want retryable Backend outage", count, err)
	}
	if len(state.acked) != 0 || len(state.failed) != 1 || state.failed[0].permanent {
		t.Fatalf("Backend outage must defer delivery: acked=%v failed=%+v", state.acked, state.failed)
	}
}

func TestDeliveryWorkerStopsWhenCanonicalHandleChanges(t *testing.T) {
	state, _, worker, eligibility := newDeliveryFixture(t, http.StatusAccepted)
	eligibility.profile.Handle = "alice_renamed"
	count, err := worker.ProcessBatch(context.Background())
	if count != 1 || err == nil {
		t.Fatalf("ProcessBatch count=%d err=%v, want stale actor rejection", count, err)
	}
	if len(state.acked) != 0 || len(state.failed) != 1 || !state.failed[0].permanent {
		t.Fatalf("stale actor delivery was not stopped: acked=%v failed=%+v", state.acked, state.failed)
	}
}

func TestValidateInboxURLRejectsUnsafeTargets(t *testing.T) {
	for _, value := range []string{
		"http://remote.example/inbox",
		"https://user:password@remote.example/inbox",
		"https://remote.example/inbox#fragment",
		"file:///etc/passwd",
		"not a URL",
	} {
		if err := validateInboxURL(value); err == nil {
			t.Fatalf("accepted unsafe inbox URL %q", value)
		}
	}
	if err := validateInboxURL("https://remote.example/inbox?shared=true"); err != nil {
		t.Fatalf("rejected valid HTTPS inbox URL: %v", err)
	}
}
