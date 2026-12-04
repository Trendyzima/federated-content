package store

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"database/sql"
	_ "embed"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

//go:embed schema.sql
var schema string

const maxDeliveryAttempts = 12

// schemaMigrationLock serializes embedded schema application across processes.
// Multiple service replicas may start against an empty database simultaneously.
const schemaMigrationLock int64 = 0x5445535441475241

type Store struct {
	db       *sql.DB
	actorKey []byte
}

type Actor struct {
	UserID        string
	Username      string
	ActorURI      string
	PublicKeyID   string
	PublicKeyPEM  string
	PrivateKeyPEM string `json:"-"`
	DisplayName   string
	Summary       string
}

type Delivery struct {
	ID         int64
	ActivityID string
	ActorURI   string
	InboxURL   string
	Attempts   int
	LeaseToken string
	Payload    json.RawMessage
}

func Open(ctx context.Context, databaseURL, actorKeyEncryptionKey string) (*Store, error) {
	actorKey, err := base64.StdEncoding.DecodeString(strings.TrimSpace(actorKeyEncryptionKey))
	if err != nil || len(actorKey) != 32 {
		return nil, errors.New("FEDERATION_ACTOR_KEY_ENCRYPTION_KEY must be base64-encoded 32-byte key material")
	}
	databaseURL, err = validateDatabaseURL(databaseURL)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("pgx", databaseURL)
	if err != nil {
		return nil, fmt.Errorf("open federation database: %w", err)
	}
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(15 * time.Minute)
	db.SetConnMaxIdleTime(2 * time.Minute)
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("connect to federation database: %w", err)
	}
	if err := applySchema(ctx, db); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("migrate federation database: %w", err)
	}
	store := &Store{db: db, actorKey: actorKey}
	if err := store.migrateLegacyActorKeys(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("encrypt legacy Federation actor private keys: %w", err)
	}
	return store, nil
}

func applySchema(ctx context.Context, db *sql.DB) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquire federation migration connection: %w", err)
	}
	defer conn.Close()

	// Use a transaction-scoped advisory lock. Session-scoped advisory locks do
	// not work reliably through Neon/PgBouncer transaction pooling.
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin federation schema migration: %w", err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1)", schemaMigrationLock); err != nil {
		return fmt.Errorf("lock federation schema migration: %w", err)
	}
	if _, err := tx.ExecContext(ctx, schema); err != nil {
		return fmt.Errorf("execute federation schema: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit federation schema migration: %w", err)
	}
	return nil
}

func (s *Store) Close() error                   { return s.db.Close() }
func (s *Store) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

func (s *Store) EnsureActor(ctx context.Context, userID, username, actorURI, displayName, summary string) (Actor, error) {
	userID, username, actorURI = strings.TrimSpace(userID), strings.TrimSpace(username), strings.TrimSpace(actorURI)
	if userID == "" || username == "" || actorURI == "" {
		return Actor{}, errors.New("actor identity fields are required")
	}
	existing, err := s.getActor(ctx, "local_user_id", userID)
	if err == nil {
		_, err = s.db.ExecContext(ctx, `UPDATE local_actors SET username=$2, actor_uri=$3, public_key_id=$4, display_name=$5, summary=$6, updated_at=NOW() WHERE local_user_id=$1`,
			userID, username, actorURI, actorURI+"#main-key", displayName, summary)
		if err != nil {
			return Actor{}, fmt.Errorf("update local actor: %w", err)
		}
		existing.Username, existing.ActorURI, existing.PublicKeyID = username, actorURI, actorURI+"#main-key"
		existing.DisplayName, existing.Summary = displayName, summary
		return existing, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Actor{}, err
	}

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return Actor{}, fmt.Errorf("generate actor signing key: %w", err)
	}
	privateDER := x509.MarshalPKCS1PrivateKey(key)
	publicDER, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		return Actor{}, fmt.Errorf("encode actor public key: %w", err)
	}
	privateKeyPEM := string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: privateDER}))
	encryptedPrivateKey, nonce, err := s.encryptActorPrivateKey(userID, privateKeyPEM)
	if err != nil {
		return Actor{}, fmt.Errorf("encrypt local actor signing key: %w", err)
	}
	actor := Actor{
		UserID: userID, Username: username, ActorURI: actorURI,
		PublicKeyID:   actorURI + "#main-key",
		PublicKeyPEM:  string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: publicDER})),
		PrivateKeyPEM: privateKeyPEM,
		DisplayName:   displayName, Summary: summary,
	}
	_, err = s.db.ExecContext(ctx, `INSERT INTO local_actors
		(local_user_id,username,actor_uri,public_key_id,public_key_pem,private_key_pem,private_key_ciphertext,private_key_nonce,private_key_version,display_name,summary)
		VALUES ($1,$2,$3,$4,$5,'',$6,$7,1,$8,$9) ON CONFLICT (local_user_id) DO NOTHING`,
		actor.UserID, actor.Username, actor.ActorURI, actor.PublicKeyID, actor.PublicKeyPEM,
		encryptedPrivateKey, nonce, actor.DisplayName, actor.Summary)
	if err != nil {
		return Actor{}, fmt.Errorf("persist local actor key: %w", err)
	}
	// Another request may have won the insert race. Always return the persisted key.
	return s.getActor(ctx, "local_user_id", userID)
}

func (s *Store) getActor(ctx context.Context, column, value string) (Actor, error) {
	if column != "local_user_id" && column != "username" && column != "actor_uri" {
		return Actor{}, errors.New("invalid actor lookup")
	}
	query := "SELECT local_user_id,username,actor_uri,public_key_id,public_key_pem,private_key_pem,private_key_ciphertext,private_key_nonce,private_key_version,display_name,summary FROM local_actors WHERE " + column + "=$1"
	var a Actor
	var legacyPEM string
	var ciphertext, nonce []byte
	var keyVersion int16
	err := s.db.QueryRowContext(ctx, query, value).Scan(
		&a.UserID, &a.Username, &a.ActorURI, &a.PublicKeyID, &a.PublicKeyPEM,
		&legacyPEM, &ciphertext, &nonce, &keyVersion, &a.DisplayName, &a.Summary,
	)
	if err != nil {
		return Actor{}, err
	}
	switch keyVersion {
	case 1:
		a.PrivateKeyPEM, err = s.decryptActorPrivateKey(a.UserID, ciphertext, nonce)
		if err != nil {
			return Actor{}, fmt.Errorf("decrypt local actor signing key: %w", err)
		}
	case 0:
		if strings.TrimSpace(legacyPEM) == "" {
			return Actor{}, errors.New("legacy local actor private key is empty")
		}
		encrypted, newNonce, encryptErr := s.encryptActorPrivateKey(a.UserID, legacyPEM)
		if encryptErr != nil {
			return Actor{}, encryptErr
		}
		result, updateErr := s.db.ExecContext(ctx, `UPDATE local_actors
			SET private_key_pem='',private_key_ciphertext=$2,private_key_nonce=$3,private_key_version=1,updated_at=NOW()
			WHERE local_user_id=$1 AND private_key_version=0`, a.UserID, encrypted, newNonce)
		if updateErr != nil {
			return Actor{}, fmt.Errorf("upgrade legacy local actor signing key: %w", updateErr)
		}
		changed, updateErr := result.RowsAffected()
		if updateErr != nil {
			return Actor{}, updateErr
		}
		if changed == 0 {
			return s.getActor(ctx, column, value)
		}
		a.PrivateKeyPEM = legacyPEM
	default:
		return Actor{}, fmt.Errorf("unsupported local actor private-key version %d", keyVersion)
	}
	return a, nil
}

// encryptActorPrivateKey uses AES-256-GCM with the stable local user ID as
// additional authenticated data, preventing ciphertext rows from being swapped
// between local actors.
func (s *Store) encryptActorPrivateKey(userID, privateKeyPEM string) ([]byte, []byte, error) {
	block, err := aes.NewCipher(s.actorKey)
	if err != nil {
		return nil, nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, nil, err
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, nil, err
	}
	ciphertext := aead.Seal(nil, nonce, []byte(privateKeyPEM), []byte(userID))
	return ciphertext, nonce, nil
}

func (s *Store) decryptActorPrivateKey(userID string, ciphertext, nonce []byte) (string, error) {
	block, err := aes.NewCipher(s.actorKey)
	if err != nil {
		return "", err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	if len(nonce) != aead.NonceSize() || len(ciphertext) < aead.Overhead() {
		return "", errors.New("encrypted local actor key envelope is malformed")
	}
	plaintext, err := aead.Open(nil, nonce, ciphertext, []byte(userID))
	if err != nil {
		return "", errors.New("encrypted local actor key authentication failed")
	}
	return string(plaintext), nil
}

// migrateLegacyActorKeys encrypts every pre-existing plaintext key before the
// service starts accepting traffic. Concurrent replicas safely race on the
// version=0 compare-and-set; only one encrypted envelope is persisted.
func (s *Store) migrateLegacyActorKeys(ctx context.Context) error {
	rows, err := s.db.QueryContext(ctx, `SELECT local_user_id,private_key_pem FROM local_actors WHERE private_key_version=0 ORDER BY local_user_id`)
	if err != nil {
		return err
	}
	type legacyKey struct{ userID, pem string }
	var pending []legacyKey
	for rows.Next() {
		var item legacyKey
		if err := rows.Scan(&item.userID, &item.pem); err != nil {
			rows.Close()
			return err
		}
		if strings.TrimSpace(item.pem) == "" {
			rows.Close()
			return fmt.Errorf("local actor %s has no legacy private key", item.userID)
		}
		pending = append(pending, item)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, item := range pending {
		ciphertext, nonce, err := s.encryptActorPrivateKey(item.userID, item.pem)
		if err != nil {
			return fmt.Errorf("encrypt actor %s: %w", item.userID, err)
		}
		_, err = s.db.ExecContext(ctx, `UPDATE local_actors
			SET private_key_pem='',private_key_ciphertext=$2,private_key_nonce=$3,private_key_version=1,updated_at=NOW()
			WHERE local_user_id=$1 AND private_key_version=0`, item.userID, ciphertext, nonce)
		if err != nil {
			return fmt.Errorf("persist encrypted actor %s: %w", item.userID, err)
		}
	}
	return nil
}

func (s *Store) ActorByUserID(ctx context.Context, id string) (Actor, error) {
	return s.getActor(ctx, "local_user_id", id)
}
func (s *Store) ActorByUsername(ctx context.Context, username string) (Actor, error) {
	return s.getActor(ctx, "username", username)
}
func (s *Store) ActorByURI(ctx context.Context, uri string) (Actor, error) {
	return s.getActor(ctx, "actor_uri", uri)
}

func (s *Store) StoreRemoteActor(ctx context.Context, actorURI, keyID, keyPEM, inboxURL, sharedInboxURL string) error {
	if actorURI == "" || keyID == "" || keyPEM == "" || inboxURL == "" {
		return errors.New("remote actor signing identity and inbox are required")
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO remote_actors (actor_uri,public_key_id,public_key_pem,inbox_url,shared_inbox_url,fetched_at)
		VALUES ($1,$2,$3,$4,$5,NOW()) ON CONFLICT (actor_uri) DO UPDATE SET
		public_key_id=EXCLUDED.public_key_id,public_key_pem=EXCLUDED.public_key_pem,
		inbox_url=EXCLUDED.inbox_url,shared_inbox_url=EXCLUDED.shared_inbox_url,fetched_at=NOW()`,
		actorURI, keyID, keyPEM, inboxURL, sharedInboxURL)
	return err
}

func (s *Store) StoreInbox(ctx context.Context, activityID, actorURI, recipientUsername, activityType string, payload []byte) (bool, error) {
	if activityID == "" || actorURI == "" || recipientUsername == "" || activityType == "" || !json.Valid(payload) {
		return false, errors.New("invalid inbox activity")
	}
	result, err := s.db.ExecContext(ctx, `INSERT INTO inbox_activities (activity_id, actor_uri, recipient_username, activity_type, payload)
		VALUES ($1,$2,$3,$4,$5::jsonb) ON CONFLICT (activity_id) DO NOTHING`, activityID, actorURI, recipientUsername, activityType, string(payload))
	if err != nil {
		return false, fmt.Errorf("persist inbox activity: %w", err)
	}
	n, err := result.RowsAffected()
	if err != nil || n == 1 {
		return n == 1, err
	}
	var storedActor, storedRecipient, storedType string
	var storedPayload []byte
	if err := s.db.QueryRowContext(ctx, `SELECT actor_uri,recipient_username,activity_type,payload FROM inbox_activities WHERE activity_id=$1`, activityID).Scan(&storedActor, &storedRecipient, &storedType, &storedPayload); err != nil {
		return false, fmt.Errorf("verify duplicate inbox activity: %w", err)
	}
	if storedActor != actorURI || storedRecipient != recipientUsername || storedType != activityType || !jsonEquivalent(storedPayload, payload) {
		return false, errors.New("ActivityPub activity ID was replayed with a different actor, recipient, type or payload")
	}
	return false, nil
}

func jsonEquivalent(left, right []byte) bool {
	var leftValue, rightValue any
	if json.Unmarshal(left, &leftValue) != nil || json.Unmarshal(right, &rightValue) != nil {
		return false
	}
	leftJSON, leftErr := json.Marshal(leftValue)
	rightJSON, rightErr := json.Marshal(rightValue)
	return leftErr == nil && rightErr == nil && string(leftJSON) == string(rightJSON)
}

func (s *Store) EnqueueOutbox(ctx context.Context, activityID, actorURI string, payload []byte, inboxes []string) error {
	if activityID == "" || actorURI == "" || !json.Valid(payload) {
		return errors.New("invalid outbox activity")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `INSERT INTO outbox_activities (activity_id,actor_uri,payload)
		VALUES ($1,$2,$3::jsonb)
		ON CONFLICT (activity_id) DO UPDATE SET activity_id=EXCLUDED.activity_id
		WHERE outbox_activities.actor_uri=EXCLUDED.actor_uri AND outbox_activities.payload=EXCLUDED.payload`,
		activityID, actorURI, string(payload))
	if err != nil {
		return fmt.Errorf("persist outbox activity: %w", err)
	}
	if affected, rowsErr := result.RowsAffected(); rowsErr != nil || affected != 1 {
		return errors.New("activity ID already exists with different actor or payload")
	}
	for _, inbox := range inboxes {
		inbox = strings.TrimSpace(inbox)
		if inbox == "" {
			continue
		}
		if err := validateStoredInboxURL(inbox); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO delivery_jobs (activity_id,inbox_url) VALUES ($1,$2) ON CONFLICT (activity_id,inbox_url) DO NOTHING`, activityID, inbox); err != nil {
			return fmt.Errorf("enqueue remote delivery: %w", err)
		}
	}
	return tx.Commit()
}

// EnqueueOutboxForLocalActor snapshots every currently authorized remote inbox
// for a Backend-verified local actor and persists all delivery jobs atomically.
// Unlike the legacy bounded lookup, it cannot silently truncate at 1,000 inboxes.
func (s *Store) EnqueueOutboxForLocalActor(ctx context.Context, activityID, actorURI, localUserID string, payload []byte) (int, error) {
	activityID, actorURI, localUserID = strings.TrimSpace(activityID), strings.TrimSpace(actorURI), strings.TrimSpace(localUserID)
	if activityID == "" || actorURI == "" || localUserID == "" || len(localUserID) > 128 || !json.Valid(payload) {
		return 0, errors.New("invalid actor outbox request")
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var insertedID string
	insertErr := tx.QueryRowContext(ctx, `INSERT INTO outbox_activities (activity_id,actor_uri,payload)
		VALUES ($1,$2,$3::jsonb)
		ON CONFLICT (activity_id) DO NOTHING
		RETURNING activity_id`, activityID, actorURI, string(payload)).Scan(&insertedID)
	if errors.Is(insertErr, sql.ErrNoRows) {
		var existingActor string
		var existingPayload []byte
		if err := tx.QueryRowContext(ctx, `SELECT actor_uri,payload FROM outbox_activities WHERE activity_id=$1`, activityID).Scan(&existingActor, &existingPayload); err != nil {
			return 0, fmt.Errorf("verify duplicate outbox activity: %w", err)
		}
		if existingActor != actorURI || !jsonEquivalent(existingPayload, payload) {
			return 0, errors.New("activity ID already exists with different actor or payload")
		}
		var existingCount int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM delivery_jobs WHERE activity_id=$1`, activityID).Scan(&existingCount); err != nil {
			return 0, fmt.Errorf("count existing remote deliveries: %w", err)
		}
		if err := tx.Commit(); err != nil {
			return 0, fmt.Errorf("commit idempotent federation replay: %w", err)
		}
		return existingCount, nil
	}
	if insertErr != nil {
		return 0, fmt.Errorf("persist outbox activity: %w", insertErr)
	}

	queued := 0
	const fanoutPageSize = 500
	afterInbox := ""
	for {
		rows, err := tx.QueryContext(ctx, `
			SELECT DISTINCT COALESCE(NULLIF(ra.shared_inbox_url, ''), ra.inbox_url, '')
			FROM remote_followers rf
			JOIN remote_actors ra ON ra.actor_uri=rf.remote_actor_uri
			WHERE rf.local_user_id=$1
			  AND COALESCE(NULLIF(ra.shared_inbox_url, ''), ra.inbox_url, '') > $2
			ORDER BY 1
			LIMIT $3`, localUserID, afterInbox, fanoutPageSize)
		if err != nil {
			return 0, fmt.Errorf("snapshot remote follower inbox page: %w", err)
		}
		page := make([]string, 0, fanoutPageSize)
		for rows.Next() {
			var inbox string
			if err := rows.Scan(&inbox); err != nil {
				rows.Close()
				return 0, fmt.Errorf("read remote follower inbox page: %w", err)
			}
			page = append(page, inbox)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return 0, fmt.Errorf("read remote follower inbox page: %w", err)
		}
		if err := rows.Close(); err != nil {
			return 0, fmt.Errorf("close remote follower inbox page: %w", err)
		}
		if len(page) == 0 {
			break
		}

		for _, inbox := range page {
			afterInbox = inbox
			inbox = strings.TrimSpace(inbox)
			if inbox == "" || validateStoredInboxURL(inbox) != nil {
				// Invalid legacy endpoints are never delivered to. They do not
				// prevent valid followers from receiving the activity.
				continue
			}
			tag, err := tx.ExecContext(ctx, `INSERT INTO delivery_jobs (activity_id,inbox_url)
				VALUES ($1,$2) ON CONFLICT (activity_id,inbox_url) DO NOTHING`, activityID, inbox)
			if err != nil {
				return 0, fmt.Errorf("enqueue remote delivery: %w", err)
			}
			affected, err := tag.RowsAffected()
			if err != nil {
				return 0, fmt.Errorf("count enqueued remote delivery: %w", err)
			}
			queued += int(affected)
		}
		if len(page) < fanoutPageSize {
			break
		}
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit complete federation fan-out: %w", err)
	}
	return queued, nil
}

func (s *Store) ListOutbox(ctx context.Context, actorURI string, limit int) ([]json.RawMessage, int, error) {
	if actorURI == "" || limit < 1 || limit > 100 {
		return nil, 0, errors.New("invalid outbox query")
	}
	var total int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM outbox_activities WHERE actor_uri=$1`, actorURI).Scan(&total); err != nil {
		return nil, 0, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT payload FROM outbox_activities WHERE actor_uri=$1 ORDER BY created_at DESC,activity_id DESC LIMIT $2`, actorURI, limit)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	items := make([]json.RawMessage, 0, limit)
	for rows.Next() {
		var payload []byte
		if err := rows.Scan(&payload); err != nil {
			return nil, 0, err
		}
		items = append(items, json.RawMessage(payload))
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

func (s *Store) ClaimDeliveries(ctx context.Context, limit int, lease time.Duration) ([]Delivery, error) {
	if limit < 1 || limit > 100 || lease < 15*time.Second || lease > 5*time.Minute {
		return nil, errors.New("invalid delivery claim bounds")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT d.id,d.activity_id,o.actor_uri,d.inbox_url,d.attempts,o.payload
		FROM delivery_jobs d JOIN outbox_activities o ON o.activity_id=d.activity_id
		WHERE d.attempts < $1 AND ((d.state IN ('pending','retry') AND d.available_at<=NOW()) OR (d.state='delivering' AND d.lease_until<NOW()))
		ORDER BY d.available_at,d.id FOR UPDATE OF d SKIP LOCKED LIMIT $2`, maxDeliveryAttempts, limit)
	if err != nil {
		return nil, err
	}
	var candidates []Delivery
	for rows.Next() {
		var d Delivery
		if err := rows.Scan(&d.ID, &d.ActivityID, &d.ActorURI, &d.InboxURL, &d.Attempts, &d.Payload); err != nil {
			rows.Close()
			return nil, err
		}
		candidates = append(candidates, d)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	for i := range candidates {
		token := make([]byte, 24)
		if _, err := rand.Read(token); err != nil {
			return nil, err
		}
		candidates[i].LeaseToken = hex.EncodeToString(token)
		_, err = tx.ExecContext(ctx, `UPDATE delivery_jobs SET state='delivering',lease_token=$2,lease_until=NOW()+($3 * INTERVAL '1 second') WHERE id=$1`, candidates[i].ID, candidates[i].LeaseToken, int(lease.Seconds()))
		if err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return candidates, nil
}

func (s *Store) AckDelivery(ctx context.Context, id int64, token string) error {
	result, err := s.db.ExecContext(ctx, `UPDATE delivery_jobs SET state='delivered',delivered_at=NOW(),lease_token=NULL,lease_until=NULL,last_error='' WHERE id=$1 AND state='delivering' AND lease_token=$2`, id, token)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n != 1 {
		return errors.New("delivery lease is no longer owned")
	}
	return err
}

func (s *Store) FailDelivery(ctx context.Context, id int64, token, reason string, permanent bool) error {
	reason = strings.TrimSpace(reason)
	if len(reason) > 1000 {
		reason = reason[:1000]
	}
	result, err := s.db.ExecContext(ctx, `UPDATE delivery_jobs SET
		attempts=attempts+1,
		state=CASE WHEN $3 OR attempts+1 >= $4 THEN 'dead_letter' ELSE 'retry' END,
		available_at=CASE WHEN $3 OR attempts+1 >= $4 THEN available_at ELSE NOW()+(LEAST(900.0,(1 << LEAST(attempts,10))::double precision*(0.5+random())) * INTERVAL '1 second') END,
		lease_token=NULL,lease_until=NULL,last_error=$5
		WHERE id=$1 AND state='delivering' AND lease_token=$2`, id, token, permanent, maxDeliveryAttempts, reason)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n != 1 {
		return errors.New("delivery lease is no longer owned")
	}
	return err
}

func (s *Store) MarkInboxProcessed(ctx context.Context, activityID string, processingErr error) error {
	if processingErr == nil {
		_, err := s.db.ExecContext(ctx, `UPDATE inbox_activities SET state='processed',processed_at=NOW(),last_error='' WHERE activity_id=$1`, activityID)
		return err
	}
	reason := processingErr.Error()
	if len(reason) > 1000 {
		reason = reason[:1000]
	}
	_, err := s.db.ExecContext(ctx, `UPDATE inbox_activities SET state='rejected',processed_at=NOW(),last_error=$2 WHERE activity_id=$1`, activityID, reason)
	return err
}

// SyncCursor reads a durable integration cursor. A missing row means the
// consumer has not yet processed any events.
var syncStateKeyPattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,63}$`)

// SyncCursor reads a durable integration cursor. A missing row means the consumer has not yet processed any events.
func (s *Store) SyncCursor(ctx context.Context, key string) (string, error) {
	if !syncStateKeyPattern.MatchString(key) {
		return "", errors.New("invalid federation sync-state key")
	}
	var cursor string
	err := s.db.QueryRowContext(ctx, `SELECT cursor_value FROM federation_sync_state WHERE state_key=$1`, key).Scan(&cursor)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read federation sync cursor: %w", err)
	}
	return cursor, nil
}

// SaveSyncCursor advances only after the corresponding activity or dead letter is durable.
func (s *Store) SaveSyncCursor(ctx context.Context, key, cursor string) error {
	if !syncStateKeyPattern.MatchString(key) || len(cursor) > 128 || strings.ContainsAny(cursor, "\r\n") {
		return errors.New("invalid federation sync cursor")
	}
	if cursor != "" {
		decoded, err := base64.RawURLEncoding.DecodeString(cursor)
		if err != nil || len(decoded) == 0 || len(decoded) > 36 {
			return errors.New("invalid federation sync cursor")
		}
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO federation_sync_state (state_key,cursor_value,updated_at) VALUES ($1,$2,NOW()) ON CONFLICT (state_key) DO UPDATE SET cursor_value=EXCLUDED.cursor_value,updated_at=NOW()`, key, cursor)
	if err != nil {
		return fmt.Errorf("save federation sync cursor: %w", err)
	}
	return nil
}

func (s *Store) RecordOutboxDeadLetter(ctx context.Context, eventID, eventType, reason string, payload []byte) error {
	if eventID == "" || len(eventID) > 36 || eventType == "" || len(eventType) > 96 || !json.Valid(payload) || (reason != "invalid_event" && reason != "actor_no_longer_eligible") {
		return errors.New("invalid Backend outbox dead-letter record")
	}
	var accepted string
	err := s.db.QueryRowContext(ctx, `INSERT INTO federation_outbox_dead_letters (event_id,event_type,reason_code,payload) VALUES ($1,$2,$3,$4::jsonb) ON CONFLICT (event_id) DO UPDATE SET event_id=EXCLUDED.event_id WHERE federation_outbox_dead_letters.event_type=EXCLUDED.event_type AND federation_outbox_dead_letters.reason_code=EXCLUDED.reason_code AND federation_outbox_dead_letters.payload=EXCLUDED.payload RETURNING event_id`, eventID, eventType, reason, string(payload)).Scan(&accepted)
	if err != nil {
		return fmt.Errorf("persist Backend outbox dead letter or detect conflicting replay: %w", err)
	}
	return nil
}

// DeadLetter is a redacted operational view. Activity payloads are deliberately
// excluded; operators can inspect retry metadata without exposing message bodies.
type DeadLetter struct {
	Kind              string    `json:"kind"`
	DeliveryID        int64     `json:"delivery_id,omitempty"`
	ActivityID        string    `json:"activity_id"`
	ActorURI          string    `json:"actor_uri"`
	InboxURL          string    `json:"inbox_url,omitempty"`
	RecipientUsername string    `json:"recipient_username,omitempty"`
	ActivityType      string    `json:"activity_type,omitempty"`
	Attempts          int       `json:"attempts"`
	PermanentFailure  bool      `json:"permanent_failure,omitempty"`
	LastError         string    `json:"last_error"`
	CreatedAt         time.Time `json:"created_at"`
}

func (s *Store) ListDeadLetters(ctx context.Context, kind string, limit int) ([]DeadLetter, error) {
	if limit < 1 || limit > 100 {
		return nil, errors.New("dead-letter limit must be between 1 and 100")
	}
	var rows *sql.Rows
	var err error
	switch kind {
	case "delivery":
		rows, err = s.db.QueryContext(ctx, `SELECT d.id,d.activity_id,o.actor_uri,d.inbox_url,d.attempts,d.last_error,d.created_at
			FROM delivery_jobs d JOIN outbox_activities o ON o.activity_id=d.activity_id
			WHERE d.state='dead_letter' ORDER BY d.created_at,d.id LIMIT $1`, limit)
	case "inbox":
		rows, err = s.db.QueryContext(ctx, `SELECT activity_id,actor_uri,recipient_username,activity_type,attempts,permanent_failure,last_error,received_at
			FROM inbox_activities WHERE state='dead_letter'
			ORDER BY received_at,activity_id LIMIT $1`, limit)
	default:
		return nil, errors.New("dead-letter kind must be delivery or inbox")
	}
	if err != nil {
		return nil, fmt.Errorf("query federation %s dead letters: %w", kind, err)
	}
	defer rows.Close()
	items := make([]DeadLetter, 0)
	for rows.Next() {
		var item DeadLetter
		item.Kind = kind
		if kind == "delivery" {
			if err := rows.Scan(&item.DeliveryID, &item.ActivityID, &item.ActorURI, &item.InboxURL, &item.Attempts, &item.LastError, &item.CreatedAt); err != nil {
				return nil, fmt.Errorf("scan federation delivery dead letter: %w", err)
			}
		} else {
			if err := rows.Scan(&item.ActivityID, &item.ActorURI, &item.RecipientUsername, &item.ActivityType, &item.Attempts, &item.PermanentFailure, &item.LastError, &item.CreatedAt); err != nil {
				return nil, fmt.Errorf("scan federation inbox dead letter: %w", err)
			}
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate federation %s dead letters: %w", kind, err)
	}
	return items, nil
}

func (s *Store) DeadLetterCounts(ctx context.Context) (int64, int64, error) {
	var deliveries, inbox int64
	err := s.db.QueryRowContext(ctx, `SELECT
		(SELECT count(*) FROM delivery_jobs WHERE state='dead_letter'),
		(SELECT count(*) FROM inbox_activities WHERE state='dead_letter')`).Scan(&deliveries, &inbox)
	if err != nil {
		return 0, 0, fmt.Errorf("count federation dead letters: %w", err)
	}
	return deliveries, inbox, nil
}

// RetryDelivery requeues only a terminal delivery. The normal worker still
// revalidates current actor eligibility and inbox reachability before sending.
func (s *Store) RetryDelivery(ctx context.Context, id int64) (string, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", fmt.Errorf("begin federation delivery recovery: %w", err)
	}
	defer tx.Rollback()
	var attempts int
	if err := tx.QueryRowContext(ctx, "SELECT attempts FROM delivery_jobs WHERE id=$1 AND state='dead_letter' FOR UPDATE", id).Scan(&attempts); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", sql.ErrNoRows
		}
		return "", fmt.Errorf("lock federation delivery dead letter: %w", err)
	}
	var activityID string
	err = tx.QueryRowContext(ctx, `UPDATE delivery_jobs
		SET state='pending',attempts=0,available_at=NOW(),lease_token=NULL,lease_until=NULL,last_error=''
		WHERE id=$1 AND state='dead_letter'
		RETURNING activity_id`, id).Scan(&activityID)
	if err != nil {
		return "", fmt.Errorf("requeue federation delivery dead letter: %w", err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO federation_recovery_audit(kind,target_id,action,attempts_before) VALUES('delivery',$1,'retry',$2)", fmt.Sprint(id), attempts); err != nil {
		return "", fmt.Errorf("audit federation delivery recovery: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return "", fmt.Errorf("commit federation delivery recovery: %w", err)
	}
	return activityID, nil
}

// RetryInbox requeues only exhausted transient processing. Permanently rejected
// signature/identity/policy failures are not eligible for this operation.
func (s *Store) RetryInbox(ctx context.Context, activityID string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin federation inbox recovery: %w", err)
	}
	defer tx.Rollback()
	var attempts int
	if err := tx.QueryRowContext(ctx, "SELECT attempts FROM inbox_activities WHERE activity_id=$1 AND state='dead_letter' AND permanent_failure=FALSE FOR UPDATE", activityID).Scan(&attempts); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return sql.ErrNoRows
		}
		return fmt.Errorf("lock federation inbox dead letter: %w", err)
	}
	result, err := tx.ExecContext(ctx, `UPDATE inbox_activities
		SET state='retry',attempts=0,available_at=NOW(),lease_token=NULL,lease_until=NULL,
		    processed_at=NULL,last_error='',permanent_failure=FALSE
		WHERE activity_id=$1 AND state='dead_letter' AND permanent_failure=FALSE`, activityID)
	if err != nil {
		return fmt.Errorf("requeue federation inbox dead letter: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected != 1 {
		return sql.ErrNoRows
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO federation_recovery_audit(kind,target_id,action,attempts_before) VALUES('inbox',$1,'retry',$2)", activityID, attempts); err != nil {
		return fmt.Errorf("audit federation inbox recovery: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit federation inbox recovery: %w", err)
	}
	return nil
}
