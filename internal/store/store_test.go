package store

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

const testActorKeyEncryptionKey = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="

func integrationStore(t *testing.T) *Store {
	t.Helper()
	dsn := os.Getenv("FEDERATION_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("FEDERATION_TEST_DATABASE_URL is not configured")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s, err := Open(ctx, dsn, testActorKeyEncryptionKey)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestDurableActorInboxOutboxAndDeliveryLease(t *testing.T) {
	s := integrationStore(t)
	ctx := context.Background()
	suffix := time.Now().UTC().Format("150405000000")
	userID := "test_user_" + suffix
	actorURI := "https://federation.testagram.site/users/" + userID
	first, err := s.EnsureActor(ctx, userID, "tester_"+suffix, actorURI, "Test Actor", "Test summary")
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.EnsureActor(ctx, userID, first.Username, actorURI, "Updated Actor", "Updated summary")
	if err != nil {
		t.Fatal(err)
	}
	if first.PrivateKeyPEM == "" || first.PrivateKeyPEM != second.PrivateKeyPEM || first.PublicKeyPEM != second.PublicKeyPEM {
		t.Fatal("actor key material was not durably and consistently persisted")
	}
	var plaintext string
	var ciphertext, nonce []byte
	var keyVersion int16
	if err := s.db.QueryRowContext(ctx, `SELECT private_key_pem,private_key_ciphertext,private_key_nonce,private_key_version FROM local_actors WHERE local_user_id=$1`, userID).Scan(&plaintext, &ciphertext, &nonce, &keyVersion); err != nil {
		t.Fatal(err)
	}
	if plaintext != "" || len(ciphertext) < 16 || len(nonce) != 12 || keyVersion != 1 {
		t.Fatalf("actor private key was not encrypted at rest: plaintext=%t ciphertext=%d nonce=%d version=%d", plaintext != "", len(ciphertext), len(nonce), keyVersion)
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE local_actors SET private_key_pem='forbidden-plaintext' WHERE local_user_id=$1`, userID); err == nil {
		t.Fatal("database constraint allowed plaintext to coexist with an encrypted actor key")
	}

	// Simulate a pre-encryption actor row and prove startup migration converts
	// it to ciphertext without changing the key used for ActivityPub signatures.
	legacyUserID := userID + "_legacy"
	legacyActorURI := actorURI + "/legacy"
	if _, err := s.db.ExecContext(ctx, `INSERT INTO local_actors
		(local_user_id,username,actor_uri,public_key_id,public_key_pem,private_key_pem,display_name,summary)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8)`,
		legacyUserID, "legacy_"+suffix, legacyActorURI, legacyActorURI+"#main-key",
		first.PublicKeyPEM, first.PrivateKeyPEM, "Legacy Actor", ""); err != nil {
		t.Fatal(err)
	}
	if err := s.migrateLegacyActorKeys(ctx); err != nil {
		t.Fatal(err)
	}
	var legacyPlaintext string
	var legacyCiphertext, legacyNonce []byte
	var legacyVersion int16
	if err := s.db.QueryRowContext(ctx, `SELECT private_key_pem,private_key_ciphertext,private_key_nonce,private_key_version
		FROM local_actors WHERE local_user_id=$1`, legacyUserID).Scan(
		&legacyPlaintext, &legacyCiphertext, &legacyNonce, &legacyVersion); err != nil {
		t.Fatal(err)
	}
	if legacyPlaintext != "" || len(legacyCiphertext) < 16 || len(legacyNonce) != 12 || legacyVersion != 1 {
		t.Fatalf("legacy actor key was not upgraded: plaintext=%t ciphertext=%d nonce=%d version=%d",
			legacyPlaintext != "", len(legacyCiphertext), len(legacyNonce), legacyVersion)
	}
	legacyActor, err := s.ActorByUserID(ctx, legacyUserID)
	if err != nil || legacyActor.PrivateKeyPEM != first.PrivateKeyPEM {
		t.Fatalf("legacy actor signing key changed during encryption: err=%v", err)
	}
	activity := []byte("{\"id\":\"https://remote.example/activities/1\",\"type\":\"Follow\",\"actor\":\"https://remote.example/users/a\",\"object\":\"" + actorURI + "\"}")
	inserted, err := s.StoreInbox(ctx, "https://remote.example/activities/1", "https://remote.example/users/a", first.Username, "Follow", activity)
	if err != nil || !inserted {
		t.Fatalf("first inbox insert inserted=%v err=%v", inserted, err)
	}
	inserted, err = s.StoreInbox(ctx, "https://remote.example/activities/1", "https://remote.example/users/a", first.Username, "Follow", activity)
	if err != nil || inserted {
		t.Fatalf("duplicate inbox activity was not idempotent inserted=%v err=%v", inserted, err)
	}

	activityID := actorURI + "/activities/1"
	outbound := []byte("{\"id\":\"" + activityID + "\",\"type\":\"Create\"}")
	if err := s.EnqueueOutbox(ctx, activityID, actorURI, outbound, []string{"https://remote.example/inbox"}); err != nil {
		t.Fatal(err)
	}
	claimed, err := s.ClaimDeliveries(ctx, 10, 90*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var delivery *Delivery
	for i := range claimed {
		if claimed[i].ActivityID == activityID {
			delivery = &claimed[i]
			break
		}
	}
	if delivery == nil || delivery.LeaseToken == "" {
		t.Fatal("delivery was not claimed with a lease")
	}
	if delivery.ActorURI != actorURI {
		t.Fatalf("claimed delivery actor URI=%q want=%q", delivery.ActorURI, actorURI)
	}
	if err := s.AckDelivery(ctx, delivery.ID, delivery.LeaseToken); err != nil {
		t.Fatal(err)
	}
	if err := s.AckDelivery(ctx, delivery.ID, delivery.LeaseToken); err == nil {
		t.Fatal("stale delivery lease acknowledged twice")
	}
}

func TestDeliveryFailureCanBeDeadLettered(t *testing.T) {
	s := integrationStore(t)
	ctx := context.Background()
	suffix := time.Now().UTC().Format("150405000000")
	userID := "test_dlq_" + suffix
	actorURI := "https://federation.testagram.site/users/" + userID
	if _, err := s.EnsureActor(ctx, userID, "dlq_"+suffix, actorURI, "DLQ", ""); err != nil {
		t.Fatal(err)
	}
	activityID := actorURI + "/activities/dead-letter"
	outbound := []byte("{\"id\":\"" + activityID + "\",\"type\":\"Create\"}")
	if err := s.EnqueueOutbox(ctx, activityID, actorURI, outbound, []string{"https://remote.example/inbox"}); err != nil {
		t.Fatal(err)
	}
	claimed, err := s.ClaimDeliveries(ctx, 10, 90*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range claimed {
		if d.ActivityID == activityID {
			if err := s.FailDelivery(ctx, d.ID, d.LeaseToken, "remote rejected permanently", true); err != nil {
				t.Fatal(err)
			}
		}
	}
	var state string
	if err := s.db.QueryRowContext(ctx, "SELECT state FROM delivery_jobs WHERE activity_id=$1", activityID).Scan(&state); err != nil {
		t.Fatal(err)
	}
	if state != "dead_letter" {
		t.Fatalf("state=%q, want dead_letter", state)
	}
}

func TestConcurrentOpenSerializesSchemaMigration(t *testing.T) {
	dsn := os.Getenv("FEDERATION_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("FEDERATION_TEST_DATABASE_URL is not configured")
	}
	const workers = 8
	start := make(chan struct{})
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			s, err := Open(ctx, dsn, testActorKeyEncryptionKey)
			if err != nil {
				errs <- err
				return
			}
			if err := s.Ping(ctx); err != nil {
				errs <- err
			}
			if err := s.Close(); err != nil {
				errs <- err
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent schema initialization failed: %v", err)
	}
}

func TestInboxLeaseRetryAndDeadLetterLifecycle(t *testing.T) {
	s := integrationStore(t)
	ctx := context.Background()
	suffix := time.Now().UTC().Format("150405000000")
	actorURI := "https://remote.example/users/inbox_" + suffix
	recipient := "inbox_" + suffix

	ackedID := "https://remote.example/activities/inbox-ack-" + suffix
	ackedPayload := []byte("{\"id\":\"" + ackedID + "\",\"type\":\"Follow\",\"actor\":\"" + actorURI + "\",\"object\":\"https://federation.testagram.site/users/test\"}")
	inserted, err := s.StoreInbox(ctx, ackedID, actorURI, recipient, "Follow", ackedPayload)
	if err != nil || !inserted {
		t.Fatalf("StoreInbox() inserted=%v err=%v", inserted, err)
	}
	inserted, err = s.StoreInbox(ctx, ackedID, actorURI, recipient, "Follow", ackedPayload)
	if err != nil || inserted {
		t.Fatalf("identical replay should be idempotent inserted=%v err=%v", inserted, err)
	}
	conflicting := []byte("{\"id\":\"" + ackedID + "\",\"type\":\"Like\",\"actor\":\"" + actorURI + "\",\"object\":\"https://federation.testagram.site/users/test\"}")
	if _, err := s.StoreInbox(ctx, ackedID, actorURI, recipient, "Like", conflicting); err == nil {
		t.Fatal("same ActivityPub ID with a different type or payload must be rejected")
	}

	claimed, err := s.ClaimInbox(ctx, 100, 45*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var acked *InboxActivity
	for i := range claimed {
		if claimed[i].ActivityID == ackedID {
			acked = &claimed[i]
			break
		}
	}
	if acked == nil || acked.Attempts != 1 || acked.LeaseToken == "" {
		t.Fatalf("inbox item was not leased with attempt 1: %#v", acked)
	}
	if err := s.AckInbox(ctx, acked.ActivityID, acked.LeaseToken); err != nil {
		t.Fatal(err)
	}
	if err := s.AckInbox(ctx, acked.ActivityID, acked.LeaseToken); err == nil {
		t.Fatal("stale inbox lease acknowledged twice")
	}

	retryID := "https://remote.example/activities/inbox-retry-" + suffix
	retryPayload := []byte("{\"id\":\"" + retryID + "\",\"type\":\"Follow\",\"actor\":\"" + actorURI + "\",\"object\":\"https://federation.testagram.site/users/test\"}")
	if inserted, err := s.StoreInbox(ctx, retryID, actorURI, recipient, "Follow", retryPayload); err != nil || !inserted {
		t.Fatalf("retry inbox insert inserted=%v err=%v", inserted, err)
	}
	claimed, err = s.ClaimInbox(ctx, 100, 45*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var retry *InboxActivity
	for i := range claimed {
		if claimed[i].ActivityID == retryID {
			retry = &claimed[i]
			break
		}
	}
	if retry == nil {
		t.Fatal("retry inbox item was not claimed")
	}
	if err := s.FailInbox(ctx, retry.ActivityID, retry.LeaseToken, "temporary Backend outage", false); err != nil {
		t.Fatal(err)
	}
	var state string
	var attempts int
	if err := s.db.QueryRowContext(ctx, "SELECT state,attempts FROM inbox_activities WHERE activity_id=$1", retryID).Scan(&state, &attempts); err != nil {
		t.Fatal(err)
	}
	if state != "retry" || attempts != 1 {
		t.Fatalf("transient failure state=%q attempts=%d, want retry/1", state, attempts)
	}
	if _, err := s.db.ExecContext(ctx, "UPDATE inbox_activities SET available_at=NOW()-INTERVAL '1 second' WHERE activity_id=$1", retryID); err != nil {
		t.Fatal(err)
	}
	claimed, err = s.ClaimInbox(ctx, 100, 45*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	retry = nil
	for i := range claimed {
		if claimed[i].ActivityID == retryID {
			retry = &claimed[i]
			break
		}
	}
	if retry == nil || retry.Attempts != 2 {
		t.Fatalf("retry item was not reclaimed with attempt 2: %#v", retry)
	}
	if err := s.FailInbox(ctx, retry.ActivityID, retry.LeaseToken, "unsupported activity type", true); err != nil {
		t.Fatal(err)
	}
	var permanentFailure bool
	if err := s.db.QueryRowContext(ctx, "SELECT state,permanent_failure FROM inbox_activities WHERE activity_id=$1", retryID).Scan(&state, &permanentFailure); err != nil {
		t.Fatal(err)
	}
	if state != "dead_letter" || !permanentFailure {
		t.Fatalf("permanent inbox failure state=%q permanent_failure=%v, want dead_letter/true", state, permanentFailure)
	}
	if err := s.RetryInbox(ctx, retryID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("permanently rejected inbox activity must not be retryable, got %v", err)
	}

	exhaustedID := "https://remote.example/activities/inbox-exhausted-" + suffix
	exhaustedPayload := []byte(fmt.Sprintf(`{"id":%q,"type":"Follow","actor":%q,"object":"https://federation.testagram.site/users/test"}`, exhaustedID, actorURI))
	if inserted, err := s.StoreInbox(ctx, exhaustedID, actorURI, recipient, "Follow", exhaustedPayload); err != nil || !inserted {
		t.Fatalf("exhausted inbox insert inserted=%v err=%v", inserted, err)
	}
	if _, err := s.db.ExecContext(ctx, "UPDATE inbox_activities SET attempts=$2,state='retry',available_at=NOW()-INTERVAL '1 second' WHERE activity_id=$1", exhaustedID, maxInboxAttempts); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ClaimInbox(ctx, 100, 45*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := s.db.QueryRowContext(ctx, "SELECT state,permanent_failure FROM inbox_activities WHERE activity_id=$1", exhaustedID).Scan(&state, &permanentFailure); err != nil {
		t.Fatal(err)
	}
	if state != "dead_letter" || permanentFailure {
		t.Fatalf("exhausted transient inbox state=%q permanent_failure=%v, want dead_letter/false", state, permanentFailure)
	}
	if err := s.RetryInbox(ctx, exhaustedID); err != nil {
		t.Fatalf("exhausted transient inbox item should be retryable: %v", err)
	}
	if err := s.db.QueryRowContext(ctx, "SELECT state FROM inbox_activities WHERE activity_id=$1", exhaustedID).Scan(&state); err != nil {
		t.Fatal(err)
	}
	if state != "retry" {
		t.Fatalf("requeued exhausted transient inbox state=%q, want retry", state)
	}
}

func TestRemoteFollowerInboxPaginationIsStableAndDeduplicated(t *testing.T) {
	s := integrationStore(t)
	ctx := context.Background()
	userID := fmt.Sprintf("fanout_%d", time.Now().UnixNano())
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	const actors = 1003
	for i := 0; i < actors; i++ {
		actorURI := fmt.Sprintf("https://remote-%04d.example/users/actor", i)
		inbox := fmt.Sprintf("https://remote-%04d.example/inbox", i)
		shared := ""
		if i < 2 {
			shared = "https://shared.example/inbox"
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO remote_actors
			(actor_uri,public_key_id,public_key_pem,inbox_url,shared_inbox_url)
			VALUES ($1,$2,'test-key',$3,$4)`,
			actorURI, actorURI+"#main-key", inbox, shared); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO remote_followers(local_user_id,remote_actor_uri)
			VALUES ($1,$2)`, userID, actorURI); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO remote_actors
		(actor_uri,public_key_id,public_key_pem,inbox_url)
		VALUES ($1,$2,'test-key','http://invalid.example/inbox')`,
		"https://invalid.example/users/actor", "https://invalid.example/users/actor#main-key"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO remote_followers(local_user_id,remote_actor_uri)
		VALUES ($1,$2)`, userID, "https://invalid.example/users/actor"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	after := ""
	seen := make(map[string]bool)
	pageSizes := []int{}
	for {
		page, next, more, err := s.RemoteFollowerInboxesPage(ctx, userID, after, 500)
		if err != nil {
			t.Fatal(err)
		}
		pageSizes = append(pageSizes, len(page))
		for _, inbox := range page {
			if seen[inbox] {
				t.Fatalf("duplicate inbox returned across pages: %s", inbox)
			}
			seen[inbox] = true
		}
		if !more {
			break
		}
		if next == "" || next <= after {
			t.Fatalf("pagination cursor did not advance: after=%q next=%q", after, next)
		}
		after = next
	}
	if len(seen) != 1002 {
		t.Fatalf("distinct valid inbox count=%d, want 1002", len(seen))
	}
	if len(pageSizes) != 3 || pageSizes[0] != 499 || pageSizes[1] != 500 || pageSizes[2] != 3 {
		t.Fatalf("unexpected fan-out page sizes: %v", pageSizes)
	}
	if seen["http://invalid.example/inbox"] {
		t.Fatal("unsafe persisted inbox URL was returned for delivery")
	}
}

func TestEnqueueOutboxForLocalActorFansOutAllFollowersAtomically(t *testing.T) {
	s := integrationStore(t)
	ctx := context.Background()
	userID := fmt.Sprintf("outbox_fanout_%d", time.Now().UnixNano())

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	const actors = 1003
	for i := 0; i < actors; i++ {
		actorURI := fmt.Sprintf("https://fanout-%04d.example/users/actor", i)
		inbox := fmt.Sprintf("https://fanout-%04d.example/inbox", i)
		shared := ""
		if i < 2 {
			shared = "https://fanout-shared.example/inbox"
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO remote_actors
			(actor_uri,public_key_id,public_key_pem,inbox_url,shared_inbox_url)
			VALUES ($1,$2,'test-key',$3,$4)`,
			actorURI, actorURI+"#main-key", inbox, shared); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO remote_followers(local_user_id,remote_actor_uri)
			VALUES ($1,$2)`, userID, actorURI); err != nil {
			t.Fatal(err)
		}
	}
	invalidActor := "https://invalid-fanout.example/users/actor"
	if _, err := tx.ExecContext(ctx, `INSERT INTO remote_actors
		(actor_uri,public_key_id,public_key_pem,inbox_url)
		VALUES ($1,$2,'test-key','http://invalid-fanout.example/inbox')`,
		invalidActor, invalidActor+"#main-key"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO remote_followers(local_user_id,remote_actor_uri)
		VALUES ($1,$2)`, userID, invalidActor); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	activityID := fmt.Sprintf("https://federation.testagram.site/activities/fanout-%d", time.Now().UnixNano())
	payload := []byte(fmt.Sprintf(`{"id":%q,"type":"Create"}`, activityID))
	count, err := s.EnqueueOutboxForLocalActor(ctx, activityID, "https://federation.testagram.site/users/"+userID, userID, payload)
	if err != nil {
		t.Fatal(err)
	}
	if count != 1002 {
		t.Fatalf("recipient count=%d, want 1002 distinct safe inboxes", count)
	}
	var persisted int
	if err := s.db.QueryRowContext(ctx, "SELECT count(*) FROM delivery_jobs WHERE activity_id=$1", activityID).Scan(&persisted); err != nil {
		t.Fatal(err)
	}
	if persisted != 1002 {
		t.Fatalf("persisted delivery count=%d, want 1002", persisted)
	}

	replayed, err := s.EnqueueOutboxForLocalActor(ctx, activityID, "https://federation.testagram.site/users/"+userID, userID, payload)
	if err != nil {
		t.Fatal(err)
	}
	if replayed != 1002 {
		t.Fatalf("idempotent replay recipient count=%d, want existing count 1002", replayed)
	}
	if err := s.db.QueryRowContext(ctx, "SELECT count(*) FROM delivery_jobs WHERE activity_id=$1", activityID).Scan(&persisted); err != nil {
		t.Fatal(err)
	}
	if persisted != 1002 {
		t.Fatalf("idempotent replay duplicated deliveries: count=%d", persisted)
	}

	conflicting := []byte(fmt.Sprintf(`{"id":%q,"type":"Like"}`, activityID))
	if _, err := s.EnqueueOutboxForLocalActor(ctx, activityID, "https://federation.testagram.site/users/"+userID, userID, conflicting); err == nil {
		t.Fatal("same ActivityPub ID with a different payload must be rejected")
	}
}

func TestActorPrivateKeyEncryptionAuthenticatesActorBinding(t *testing.T) {
	key, err := base64.StdEncoding.DecodeString(testActorKeyEncryptionKey)
	if err != nil {
		t.Fatal(err)
	}
	store := &Store{actorKey: key}
	const userID = "actor-user-1"
	const privatePEM = "test private key material"
	ciphertext, nonce, err := store.encryptActorPrivateKey(userID, privatePEM)
	if err != nil {
		t.Fatal(err)
	}
	got, err := store.decryptActorPrivateKey(userID, ciphertext, nonce)
	if err != nil || got != privatePEM {
		t.Fatalf("decrypt actor key got=%q err=%v", got, err)
	}
	if _, err := store.decryptActorPrivateKey("different-actor", ciphertext, nonce); err == nil {
		t.Fatal("ciphertext must not be transferable between actor identities")
	}
	tampered := append([]byte(nil), ciphertext...)
	tampered[len(tampered)-1] ^= 0x01
	if _, err := store.decryptActorPrivateKey(userID, tampered, nonce); err == nil {
		t.Fatal("tampered actor key ciphertext must fail authentication")
	}
}

func TestStartupMigrationEncryptsLegacyPlaintextActorKeys(t *testing.T) {
	s := integrationStore(t)
	ctx := context.Background()
	userID := fmt.Sprintf("legacy_actor_%d", time.Now().UnixNano())
	username := fmt.Sprintf("legacy_%d", time.Now().UnixNano())
	actorURI := "https://federation.testagram.site/users/" + username
	const legacyPEM = "-----BEGIN RSA PRIVATE KEY-----\nlegacy fixture private material\n-----END RSA PRIVATE KEY-----"
	if _, err := s.db.ExecContext(ctx, `INSERT INTO local_actors
		(local_user_id,username,actor_uri,public_key_id,public_key_pem,private_key_pem,display_name,summary)
		VALUES($1,$2,$3,$4,'public-key-fixture',$5,$2,'')`,
		userID, username, actorURI, actorURI+"#main-key", legacyPEM); err != nil {
		t.Fatalf("insert legacy plaintext actor fixture: %v", err)
	}

	if err := s.migrateLegacyActorKeys(ctx); err != nil {
		t.Fatalf("migrate legacy actor private key: %v", err)
	}
	var plaintext string
	var ciphertext, nonce []byte
	var version int16
	if err := s.db.QueryRowContext(ctx, `SELECT private_key_pem,private_key_ciphertext,private_key_nonce,private_key_version
		FROM local_actors WHERE local_user_id=$1`, userID).Scan(&plaintext, &ciphertext, &nonce, &version); err != nil {
		t.Fatal(err)
	}
	if plaintext != "" || len(ciphertext) < 16 || len(nonce) != 12 || version != 1 {
		t.Fatalf("legacy actor key remained plaintext or malformed: plaintext=%t ciphertext=%d nonce=%d version=%d", plaintext != "", len(ciphertext), len(nonce), version)
	}
	actor, err := s.ActorByUserID(ctx, userID)
	if err != nil {
		t.Fatalf("read migrated actor key: %v", err)
	}
	if actor.PrivateKeyPEM != legacyPEM {
		t.Fatal("legacy actor private key did not round-trip through authenticated decryption")
	}
}

func TestActorPrivateKeyIsNeverJSONSerialized(t *testing.T) {
	encoded, err := json.Marshal(Actor{UserID: "actor-1", PrivateKeyPEM: "must-not-leak"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), "must-not-leak") || strings.Contains(string(encoded), "PrivateKeyPEM") {
		t.Fatalf("Actor JSON leaked private signing material: %s", encoded)
	}
}
