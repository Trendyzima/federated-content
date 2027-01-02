# Testagram Federated Content

ActivityPub protocol implementation and conformance source for the Blueski/Testagram platform. This repository is **not an independently deployed product runtime** and does not own product identity, authorization, durable product data, media bytes or public application traffic. The authoritative application runtime is [`Trendyzima/blogger-and-GitHub-`](https://github.com/Trendyzima/blogger-and-GitHub-); it owns the user-facing application, API routes, D1-backed product state, identity and authorization, feeds, social actions, publishing orchestration, notifications, commerce and production deployment. Federation capabilities are integrated there only through explicitly approved contracts and routes.

## Authoritative ten-repository ownership and boundaries

| Repository | Owns | Must not own |
| --- | --- | --- |
| **[Main webapp and runtime](https://github.com/Trendyzima/blogger-and-GitHub-)** | Sole product runtime; identity, sessions, authorization, D1-backed product state, feeds, social actions, publishing, moderation, notifications, commerce, production federation routes and deployment | Member-owned Blogger media origin; protocol implementation internals |
| [Testagram Flutter Client](https://github.com/Trendyzima/testagram-flutter-client-) | Native UI, presentation, device interactions and Main API consumption | Canonical identity, permissions, durable product state or independent service authority |
| [testagram-api](https://github.com/Trendyzima/testagram-api) | Canonical API contracts, schemas, SDKs, route inventory, source pins and compatibility governance | Product runtime, product data or service authorization |
| [Actions Rank](https://github.com/Trendyzima/actions-rank) | Cross-repository CI, immutable source verification, acknowledgments and offline ranking evaluation | Production ranking, product runtime, member data or production mutation |
| [Federation](https://github.com/Trendyzima/federation) | Portable ActivityPub/WebFinger primitives, parsing, validation, serialization and protocol conformance | Product identity, durable product state, production routes or independent runtime |
| [Testagram CDN](https://github.com/Trendyzima/cdn-) | Blogger-origin media-delivery compatibility and conformance fixtures | Product visibility, ownership, authorization or independent media origin |
| [the-algorithm](https://github.com/Trendyzima/the-algorithm) | Ranking research and deterministic evaluation components for Main-authorized candidates | Candidate authorization, identity or canonical post hydration |
| [Community Notes](https://github.com/Trendyzima/communitynotes) | Notes methodology, contribution/scoring research and offline evaluation | Product records, identity, permissions or moderation authority |
| [Testagram Backend](https://github.com/Trendyzima/Testagram-backend-) | Optional bounded Blogger video-feed metadata ingestion/staging worker | Public API, identity, sessions, product database, media origin or general backend |
| **Federated Content (this repository)** | Go reference implementation for signed ActivityPub ingress, inbox/outbox processing, remote activity lifecycle and delivery-state conformance | Independent production runtime, local account authority, product authorization, canonical posts, feed ranking or media ownership |

`Trendyzima/Testagram-data-centre-` is auxiliary read-only lifecycle/recovery conformance support outside the authoritative ten. It is not a platform organ, is not a mesh receiver and must not count toward ten-node acceptance.

The application request path is:

`Flutter client → Main webapp/runtime → reviewed API contracts → Main-owned production routes`

Main is the only product runtime and authorization authority. Each member publishes through their own connected Blogger blog; Blogger remains the durable media origin. The `federation` repository supplies portable protocol primitives. This repository supplies a Go reference processing/conformance implementation. Neither repository is a standalone production service; Main owns production execution, identity, consent, authorization and durable product state.
## Historical architecture notes

Older six-runtime and seven-repository diagrams below are retained only as historical implementation context. They are superseded wherever they assign product identity or API authority to Backend, runtime/database/storage operations to Data Centre, or an independently deployed federation service to this repository. The historical diagrams and contract links are not production topology or deployment evidence.

The canonical API control-plane documents are release-governance references. They do not imply live DNS, deployed workers, successful peer delivery or production acceptance. Those require the corresponding G0–G7 evidence.

## Reference implementation status — not production acceptance

This repository contains a Go reference implementation and conformance surface for signed ActivityPub ingress, actor/object handling, inbox processing, durable delivery records and bounded outbound delivery. Its current code includes PostgreSQL-backed state and a private legacy Backend callback. These capabilities are useful for protocol and failure-mode testing, but they are **not evidence of a deployed production federation service** and must not be connected to production as-is.

- The private Backend dependency is a historical implementation boundary. It is not the new platform identity authority. Main must own actor identity, eligibility, consent, visibility, authorization, durable product state and production routes.
- PostgreSQL-backed actor, inbox and delivery state in this repository is reference/conformance state, not the new platform's authoritative database. Do not create or operate a competing product database.
- Signed ingress, digest/date validation, idempotent persistence, leases, retry and dead-letter behavior exist as reference code and require isolated tests against the approved Main contracts.
- Outbound delivery remains opt-in and disabled by default. A local worker flag does not authorize production activation.
- The current Main-to-reference integration is not proven. There is no claim of live peer delivery, interoperable public federation, production DNS/TLS routing or production acceptance.

**Outstanding integration gaps:** define and review the Main-owned adapter contract; replace historical private-Backend assumptions with explicit Main-owned interfaces; prove signature/key ownership and consent mapping; verify remote object visibility, block, moderation and deletion rechecks; run duplicate/replay/retry/dead-letter fault tests; and establish Mastodon/GoToSocial interoperability in isolated staging. Main remains the sole production authority throughout.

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
