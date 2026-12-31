# Testagram Federated Content

ActivityPub protocol implementation and conformance source for the Blueski/Testagram platform. This repository is **not an independently deployed product runtime** and does not own product identity, authorization, durable product data, media bytes or public application traffic. The authoritative application runtime is [`Trendyzima/blogger-and-GitHub-`](https://github.com/Trendyzima/blogger-and-GitHub-); it owns the user-facing application, API routes, D1-backed product state, identity and authorization, feeds, social actions, publishing orchestration, notifications, commerce and production deployment. Federation capabilities are integrated there only through explicitly approved contracts and routes.

## Integrated platform ownership and boundaries

| Repository | Owns | Must not own |
| --- | --- | --- |
| **[Main webapp and runtime](https://github.com/Trendyzima/blogger-and-GitHub-)** | Sole product runtime; identity, sessions, authorization, D1-backed product state, feeds, social actions, publishing orchestration, moderation, notifications, commerce, federation route orchestration and production deployment | Member-owned Blogger media origin; protocol-specific implementation internals owned by this source repository |
| [Testagram Flutter Client](https://github.com/Trendyzima/testagram-flutter-client-) | Native UI, presentation and user interactions through Main's approved APIs | Canonical identity, permissions, durable product state or independent service authority |
| [Testagram Backend](https://github.com/Trendyzima/Testagram-backend-) | Optional bounded Blogger video-feed metadata ingestion/staging worker, when explicitly enabled | Public API, identity, sessions, product database, media origin, playback proxy or standalone federation host |
| [testagram-api](https://github.com/Trendyzima/testagram-api) | API contracts, schemas, SDKs, source pins and cross-repository compatibility governance | Product runtime, product data or service authorization |
| **Federated Content (this repository)** | ActivityPub protocol implementation, protocol-state model, signatures, inbox/outbox processing foundations and conformance tests | Standalone production runtime, local account authority, product authorization, canonical posts, feed ranking or media ownership |
| [the-algorithm](https://github.com/Trendyzima/the-algorithm) | Ranking/conformance components for Main-authorized candidates | Candidate authorization, identity or canonical post hydration |
| [Testagram Data Centre](https://github.com/Trendyzima/Testagram-data-centre-) | Offline data-lifecycle, privacy, retention and recovery conformance fixtures | Product runtime, database, hosting, media origin, replica or VPS operations |
| [Testagram CDN](https://github.com/Trendyzima/cdn-) | Media-delivery compatibility and conformance components | Product visibility, ownership, authorization or an independent media origin |

The application request path is:

`Flutter client → Main webapp/runtime → approved internal contracts and protocol components`

Main is the only product runtime and authorization authority. Each member retains ownership of publishing through their own connected Blogger blog; Blogger remains the durable media origin. Federation code here supplies protocol implementation/conformance material to Main and must not be treated as evidence of a deployed standalone federation service. The Backend worker, if enabled, is limited to temporary metadata staging and is not in the product request path.

## Historical architecture notes

Older six-runtime and seven-repository diagrams below are retained only as historical implementation context. They are superseded wherever they assign product identity or API authority to Backend, runtime/database/storage operations to Data Centre, or an independently deployed federation service to this repository. The historical diagrams and contract links are not production topology or deployment evidence.

The canonical API control-plane documents are release-governance references. They do not imply live DNS, deployed workers, successful peer delivery or production acceptance. Those require the corresponding G0–G7 evidence.

## Current implementation status

This branch implements the durable ActivityPub identity and signed-ingress foundation:

- WebFinger resolves local handles through the private Backend API. Only active, explicitly opted-in profiles are eligible.
- Per-user actor documents and RSA key pairs are persisted in Federation PostgreSQL; actor keys survive service restarts.
- Actor documents and persisted outbox collections are served with ActivityPub content negotiation.
- Inbound requests are checked using RSA-SHA256 HTTP Signatures, Date and Digest validation, actor/key ownership checks, bounded request bodies and safe remote-key resolution.
- Verified remote actor metadata and inbox activities are persisted idempotently before the service returns HTTP 202.
- PostgreSQL delivery records support atomic claims, leases, acknowledgements, bounded retries and dead-letter state.
- An opt-in outbound worker claims leased delivery jobs, signs HTTP POST requests with the local actor RSA key, uses a redirect-disabled public-IP-only HTTPS client, acknowledges successful/duplicate responses, retries transient failures and dead-letters permanent rejections. It remains disabled unless `FEDERATION_DELIVERY_WORKER_ENABLED=true`.
- Readiness requires both durable Federation storage and the private Backend dependency. A missing dependency fails closed with HTTP 503.

**This is not yet a complete or production-ready federation service.** The following work remains before public federation can be enabled:

1. Run the existing leased inbox processor only in isolated staging after signed-ingress, replay, consent and Backend callback acceptance. Follow/Undo update the canonical Backend relationship; Create/Update/Delete are persisted as separately namespaced remote-object projections. Like/Announce remain quarantined until their projection and authorization contracts are implemented.
2. Preserve the single publisher direction: Backend commits its transactional outbox and pushes each authorized activity to Federation `POST /internal/v1/activities`; Federation durably enqueues delivery rows before returning HTTP 202. There is no Federation outbox poller or outbox cursor.
3. Exercise the existing Backend activity producer and signed delivery worker together in staging, including successful delivery, duplicate delivery, transient retry, permanent rejection and dead-letter replay. The worker remains disabled by default.
4. Extend the current bounded follower fan-out (maximum 1,000 distinct inboxes per activity) to cursor-paginated batches with bounded concurrency, backpressure and recipient deduplication before large-scale public release.
5. Complete cross-service tests proving remote-object pagination and viewer-specific visibility, blocks, moderation and deletion are rechecked by Backend before remote projections reach a feed.
6. Add end-to-end tests across Backend, Federation and Data Centre, plus Mastodon/GoToSocial interoperability and load tests.
7. Finish public domain routing, TLS, observability, operational recovery and production rollout controls.

These implementation notes describe protocol foundations and historical integration contracts, not the current production request topology. Any future Main-to-Federation adapter must be explicitly specified, security-reviewed and tested against Main-owned identity, consent, authorization and durable state before activation. No private Backend dependency, worker flag or historical endpoint description in this README grants deployment or activation approval.

## Service contract

- Historical service boundary: public ActivityPub ingress and discovery were implemented in this service rather than in the Flutter client or public Backend API. Current production routing must terminate at Main-owned routes and must not assume this repository is deployed.
- Historical Backend/Federation directional credentials and private endpoints are implementation-era contracts only. They do not establish an active production connection. Any replacement integration must use a new Main-owned contract and independent server-side credentials; never place credentials in clients or public workflow logs.
- Historical integration boundary: the former Backend provider owned local-user lookup and eligibility. Under the current architecture, Main owns local identity and eligibility; this repository must not create or infer local accounts from usernames.
- Main owns post visibility and permissions. Protocol records from this repository cannot grant local access.
- Activity delivery is asynchronous. Local publishing must not fail merely because a remote instance is unavailable.
- Media bytes remain on each member's own Blogger blog. ActivityPub payloads may reference only approved media URLs resolved under Main's ownership, privacy and authorization rules.

## Run locally

Requirements: Go 1.27.3+ and PostgreSQL.

```sh
cp .env.example .env
go test -race ./...
go run ./cmd/federation-api
```

The HTTP service listens on `:8081` by default for isolated development and conformance testing only. This local process is not a production deployment target.

| Endpoint | Purpose |
| --- | --- |
| `GET /healthz` | Process liveness; does not prove dependencies are ready |
| `GET /readyz` | Requires PostgreSQL and the private Backend dependency; otherwise returns 503 |
| `GET /.well-known/webfinger?resource=acct:alice@testagram.site` | Resolve the service or an eligible local account |
| `GET /users/{username}` | ActivityPub actor document; requires an ActivityPub-compatible `Accept` header |
| `GET /users/{username}/outbox` | Persisted ActivityPub outbox collection |
| `POST /users/{username}/inbox` | Verify and durably accept a signed activity; returns 202 only after persistence |
| `POST /internal/v1/remote-objects` | Private Backend-only query for public/unlisted remote ActivityPub projections; Backend supplies the viewer-authorized actor URI allowlist |
| `POST /internal/v1/atproto/feed` | Private Backend-only aggregation of public Bluesky author feeds for a bounded list of Backend-authorized DIDs |

For local development, configure `PUBLIC_BASE_URL`, `INSTANCE_DOMAIN`, `FEDERATION_DATABASE_URL`, `BACKEND_INTERNAL_URL`, `BACKEND_INTERNAL_TOKEN` and `FEDERATION_INGRESS_TOKEN` with distinct values. The outbound delivery worker is disabled by default; only set `FEDERATION_DELIVERY_WORKER_ENABLED=true` in an isolated environment after creating test delivery jobs. Do not put the private service token in a frontend, mobile bundle, public workflow log or browser request.

## Current remote feed boundary

- Signed ActivityPub `Create`, `Update` and `Delete` are accepted only after HTTP Signature, Date, Digest, actor/key ownership and local-recipient eligibility checks.
- Remote ActivityPub objects are stored separately from Testagram-native users and posts. Activity IDs are idempotent; update ordering is monotonic; Delete writes durable tombstones that prevent stale resurrection.
- Original `to`/`cc` audience fields are retained. Public and unlisted projections may be queried by Backend; followers-only and direct objects are excluded from this shared candidate endpoint.
- The Bluesky bridge can fetch public author feeds by DID, verifies that the resolved profile DID matches the requested DID, and rejects posts whose AT URI or author DID does not match.
- The legacy internal feed endpoints and Backend bearer are not an active production contract. Main must supply viewer-authorized candidate/actor allowlists only after follow, visibility, block, mute and moderation checks.
- Federation does not create Testagram accounts, auto-link protocol identities, rank posts, or decide which viewer may see a post.

## Security and reliability requirements

- Require HTTPS for public federation endpoints and remote actor/key URLs.
- Verify the HTTP signature, signed request target, Date and Digest; ensure the signing key belongs to the claimed actor.
- Reject loopback, private, link-local, metadata-service and special-purpose IP ranges. Revalidate resolved addresses to mitigate DNS rebinding.
- Bound body sizes, timeouts, redirects, pagination, recursion and outbound concurrency.
- Persist idempotency and queue state before acknowledging work. Use leases so crashed workers can be recovered without duplicate side effects.
- Retry transient remote failures with bounded exponential backoff; permanently rejected or exhausted jobs must be visible in dead-letter state.
- Never log credentials, private keys, signature material or private activity payloads.
- Treat remote content as untrusted; sanitize it before the Flutter client renders it.
- Preserve Backend visibility, blocking and account eligibility decisions. Never turn an ActivityPub receipt into authorization to view a local post.

## Next milestones

1. Define and review a Main-owned federation adapter contract before any runtime integration.
2. Prove durable inbox processing, consent enforcement, replay protection and idempotent activity handling in isolated staging.
3. Prove bounded outbound delivery, retry, dead-letter inspection and recovery without enabling public federation.
4. Prove remote-object pagination and viewer-specific visibility enforcement through Main.
5. Complete cross-repository interoperability, security and load tests.
6. Only after explicit acceptance, define production routing, telemetry, incident response and controlled rollout.

## Related repositories

- [Testagram Flutter Client](https://github.com/Trendyzima/testagram-flutter-client-)
- [Testagram Backend](https://github.com/Trendyzima/Testagram-backend-)
- [the-algorithm](https://github.com/Trendyzima/the-algorithm)
- [Testagram Data Centre](https://github.com/Trendyzima/Testagram-data-centre-)
- [Testagram CDN](https://github.com/Trendyzima/cdn-)
- [Testagram API contract control plane](https://github.com/Trendyzima/testagram-api)


## Inbound ActivityPub activation gate

Public `POST /users/{username}/inbox` acceptance is disabled by default via
`FEDERATION_INBOX_ACCEPT_ENABLED=false`. The HTTP inbox will return a
fail-closed 503 until the operator explicitly enables acceptance. Setting it
to `true` requires `FEDERATION_INBOX_WORKER_ENABLED=true`; the worker itself
requires `FEDERATION_DELIVERY_WORKER_ENABLED=true`, durable Federation
PostgreSQL and the private Backend integration. This prevents remote peers
from receiving a successful 202 while signed activities are only accumulating
in an unprocessed inbox.

Keep inbound acceptance, the inbox worker and the outbound delivery worker disabled until independent staging peer interoperability tests, signature/replay checks, durable processing, Follow/Undo projection, remote-object authorization and dead-letter operations have passed. The API contract control plane and static CI do not activate these
flags.


## InstaBox sleep and recovery contract

The authoritative cross-organ contract is [InstaBox wake/recovery v1](https://github.com/Trendyzima/testagram-api/blob/main/contracts/operations/instabox-wake-recovery-v1.json). Public edge gateways own provider wake; Federation is a protocol/runtime organ, not a provider lifecycle controller.

- Do not add InstaBox API keys, machine IDs or provider lifecycle calls to Federation.
- Signed inbox requests are acknowledged with HTTP 202 only after their verified activity and idempotency identity are durably committed. A sleeping/unavailable Backend dependency must not produce a false durable-acceptance response.
- Backend's push publisher preserves the exact activity ID across retries; Federation's durable delivery queue preserves delivery IDs, leases, bounded retry state and dead-letter records across process restarts. A retry must not create a second ActivityPub activity or lose an accepted delivery.
- Keep private Backend readiness distinct from Federation process liveness. A ready Federation process does not imply Backend/PostgreSQL readiness; a failed private dependency remains a retryable, fail-closed condition.
- Keep inbound inbox acceptance, the inbox processor and the outbound delivery worker disabled until their separate signature, consent, replay, durability, interoperability and live cold-start gates pass. The shared wake contract does not itself enable public federation.


## Local actor signing-key protection

Local ActivityPub RSA private keys are encrypted in PostgreSQL with AES-256-GCM. Configure `FEDERATION_ACTOR_KEY_ENCRYPTION_KEY` as base64-encoded 32-byte random material (generate with `openssl rand -base64 32`). Keep it in the deployment secret manager and stable across replicas. Startup encrypts legacy plaintext actor keys before serving and fails closed if encryption cannot complete. Back up the secret independently; losing it makes actor keys unrecoverable. Do not rotate without an explicit re-encryption migration. Historical database backups created before this migration may still contain plaintext private keys: restrict and encrypt those backups, apply the existing retention/expiry policy, and do not restore one into service without rerunning the startup encryption migration.
