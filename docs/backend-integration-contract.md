# Testagram Backend integration contract

## Ownership

The Testagram Backend is authoritative for local account identity, profile state, blocks, local posts, visibility, and user authorization. Federated Content is authoritative only for protocol-specific state: actor key material, remote actor/object cache, inbox receipts, delivery attempts, and federation cursors.

Do not create local copies of the backend's user table. Every local actor must resolve to a stable backend user ID and a canonical actor URI.

## Local actor resolution

The future identity adapter must resolve a requested local handle through a private backend endpoint. The response must include:

- immutable local user ID;
- canonical username and account status;
- display name, summary, avatar and profile URL;
- actor URI;
- public-key identifier and public-key material;
- inbox/outbox policy;
- current federation eligibility.

A deleted, suspended, blocked, or federation-disabled account must not be advertised as an active actor. Never accept a client-supplied actor URI or key as authoritative.

## Event contract: local post published

The backend should publish a durable, versioned event after the local post transaction commits. Recommended envelope:

    {
      "event_id": "uuid",
      "event_type": "testagram.post.published",
      "schema_version": 1,
      "occurred_at": "RFC3339 timestamp",
      "actor_id": "canonical backend user ID",
      "object_id": "canonical backend post ID",
      "visibility": "public | unlisted | followers | direct",
      "federation_eligible": true
    }

The federation service must fetch the canonical post and recipient/follower information through an authenticated backend contract rather than trusting arbitrary event payload content. Direct content must never enter public federation delivery. Private and followers-only visibility require explicit recipient authorization and protocol handling.

## Delivery semantics

- Backend event publication must use a transactional outbox so a committed post cannot lose its federation event.
- Delivery is at-least-once; every event and remote activity must be idempotent.
- Federation workers acknowledge an event only after durable acceptance into federation-owned storage.
- Remote HTTP delivery must happen outside database transactions.
- Retry transient network errors, 408, 429 and selected 5xx responses with bounded exponential backoff and jitter.
- Do not retry permanent authorization or policy 4xx responses indefinitely.
- Dead-letter exhausted deliveries with a reason and operator replay capability.

## Service authentication

Use private network routing plus mTLS where available. If signed service tokens are used, validate issuer, audience, expiry, key ID, and replay protection. Never place internal service credentials in browser-visible or mobile environment variables.

## Contract rollout

1. Agree on schema and identity semantics in both repositories.
2. Add backend transactional outbox and service-authenticated read endpoints.
3. Add federation event consumer and durable inbox/outbox tables.
4. Add contract tests using shared fixtures.
5. Enable a staging-only actor and test account.
6. Enable public federation only after signature, authorization, idempotency, and interoperability gates pass.

The Backend transactional publisher, Federation durable activity-ingress endpoint, and private actor/object/follow bridges are implemented in source. This is source-level evidence only; remote delivery, production activation and interoperability remain subject to the locked Federation acceptance gates.


## Private API client usage

The Federation service uses the Backend private API for actor discovery, readiness, canonical public-object resolution, remote-follow changes and remote-subscription verification. Local post publication has one authoritative direction: Backend commits the post and its Federation outbox event in the same transaction, then its bounded dispatcher sends the activity to Federation `POST /internal/v1/activities`. Federation durably accepts the activity and delivery jobs before returning HTTP 202; Backend acknowledges its outbox only after that acceptance. Federation does not poll a Backend outbox and exposes no `/internal/v1/federation/outbox` endpoint. This avoids two competing publishers and duplicate ActivityPub activities. Every private request uses the direction-specific service bearer, API version `1` and a request ID. Federation never reads Backend PostgreSQL, native identity/session tables or user access tokens directly.


## Private Backend bridge contract

The complete private Backend-to-Federation HTTP contract is published at
[`docs/internal/openapi/backend-private-v1.yaml`](internal/openapi/backend-private-v1.yaml).
It covers durable ActivityPub activity enqueue, Backend-authorized ActivityPub
remote-object pages, and Backend-authorized AT Protocol author feeds. All three
operations require the dedicated Federation service bearer and are private
service-to-service interfaces.

Backend supplies actor allowlists and remains authoritative for viewer-specific
follow, block, visibility and moderation decisions. Federation must not select
followed actors on behalf of a viewer or create local Testagram identities.
The API version and request ID headers are sent by the Backend client for
correlation; they do not replace the dedicated bearer credential.

## Identity-independent local account boundary

Backend remains the sole authority for canonical local accounts, passwords, email verification, sessions, authorization and account status. Federation must never create, provision, approve or authenticate a local Testagram account, and must never require a government ID, ID number, selfie, identity evidence, manual identity review or identity approval for ordinary local signup/login or for normal remote-actor protocol processing. Federation's remote actor IDs, signatures and key verification are protocol trust—not government identity verification and not a substitute account-approval system. Federation outages, delivery queues and remote interoperability must not gate local account registration, email verification or login.
