# Testagram Federated Content

The ActivityPub protocol service in Testagram's six-runtime-repository platform. The seventh repository, `testagram-api`, governs shared contracts and release compatibility; it is not a runtime service.

## Six runtime repositories + API contract control plane

| Repository | Owns | Must not own |
| --- | --- | --- |
| [Testagram Flutter Client](https://github.com/Trendyzima/testagram-flutter-client-) | Native web/mobile UI, presentation and user interactions | Canonical identity, permissions, federation delivery or media durability |
| [Testagram Backend](https://github.com/Trendyzima/Testagram-backend-) | Native Testagram identity and session lifecycle; canonical profiles, posts, follows, blocks, visibility, authorization and public API | ActivityPub protocol execution or ranking policy |
| **Federated Content (this repository)** | WebFinger, ActivityPub actors/keys, remote actor cache, signed inbox, protocol outbox and delivery workers | Canonical Testagram users/posts, permissions or media ownership |
| [Testagram Data Centre](https://github.com/Trendyzima/Testagram-data-centre-) | Federation runtime deployment, private networking, PostgreSQL operations, backups and recovery | Product identity or social application policy |
| [Testagram CDN](https://github.com/Trendyzima/cdn-) | Approved media byte delivery, edge caching and range/HLS transport | Product visibility, media ownership or federation authorization |
| [the-algorithm](https://github.com/Trendyzima/the-algorithm) | Optional ranking of Backend-authorized local/remote candidates | Candidate authorization, visibility or social graph |
| [testagram-api](https://github.com/Trendyzima/testagram-api) | OpenAPI, private contracts, event schemas, SDKs, source pins and cross-repository compatibility CI; not a runtime service | Product data, runtime requests or service authorization |

The runtime request path is:

`Testagram Flutter Client → Testagram Backend → private service APIs/events → Federation / Algorithm / Data Centre / CDN`

`testagram-api` is the contract control plane only; it is not in the runtime request path.

Only the Testagram Flutter Client talks to users. Backend remains the authority for identity, post state, authorization, visibility, social graph and media ownership. The ranker returns ordering only; Backend must re-check access and hydrate canonical post data. Federation stores protocol state and must resolve local actors through Backend. Data Centre supplies infrastructure and durable media storage.


## Canonical seven-repository circuit

This repository is one organ of the Testagram platform. Its integration must follow the shared ownership map and release gates rather than creating a parallel identity, product-data or authorization system.

| Platform organ | Canonical repository | Integration boundary |
| --- | --- | --- |
| Client | [testagram-flutter-client-](https://github.com/Trendyzima/testagram-flutter-client-) | Calls public Backend APIs and approved media URLs only; never calls this private service |
| Identity and product authority | [Testagram-backend-](https://github.com/Trendyzima/Testagram-backend-) | Owns local actors, accounts, sessions, posts, consent, visibility and authorization; calls Federation through directional private credentials |
| Infrastructure and durable storage | [Testagram-data-centre-](https://github.com/Trendyzima/Testagram-data-centre-) | Owns storage mechanics, processing, backups and recovery; does not become local identity authority |
| Media delivery | [cdn-](https://github.com/Trendyzima/cdn-) | Delivers Backend-authorized bytes; does not infer visibility or ownership |
| Protocol federation (this repository) | [federated-content](https://github.com/Trendyzima/federated-content) | Owns WebFinger, ActivityPub protocol state, signatures, inbox/outbox and remote delivery; resolves local actors and objects through Backend |
| Feed ranking | [the-algorithm](https://github.com/Trendyzima/the-algorithm) | Ranks only Backend-authorized candidate IDs; never authorizes or hydrates records |
| Contract and release governance | [testagram-api](https://github.com/Trendyzima/testagram-api) | Owns OpenAPI, private schemas, SDKs, immutable source pins and compatibility CI; never handles runtime product traffic |

### Canonical integration references

- [Seven-repository navigation and runtime dependency graph](https://github.com/Trendyzima/testagram-api/blob/main/docs/seven-repository-navigation.md)
- [Machine-readable runtime service registry](https://github.com/Trendyzima/testagram-api/blob/main/contracts/registry/services.json)
- [Immutable source pins and contract snapshots](https://github.com/Trendyzima/testagram-api/blob/main/contracts/sources.lock.json)
- [Locked G0–G7 end-to-end acceptance gates](https://github.com/Trendyzima/testagram-api/blob/main/docs/integration/locked-seven-repository-acceptance.md)
- [Backend-to-Federation ingress contract](https://github.com/Trendyzima/testagram-api/blob/main/contracts/internal/openapi/federation-ingress-v1.yaml)
- [Federation-to-Backend provider contract](https://github.com/Trendyzima/testagram-api/blob/main/contracts/internal/openapi/backend-federation-provider-v1.yaml)
- [Public ActivityPub contract](https://github.com/Trendyzima/testagram-api/blob/main/contracts/upstream/federation/public-activitypub.openapi.yaml)

### Hard trust boundaries

- Flutter never receives Federation service credentials or calls private Federation routes.
- Backend-to-Federation and Federation-to-Backend credentials are independent, directional and server-only.
- Federation never creates local Testagram users, changes local permissions, or treats remote identity as proof of a linked Testagram account.
- A signed inbound activity is untrusted protocol input until signature, replay, actor eligibility, consent and Backend policy checks pass.
- A durably accepted outbox event is not proof of remote delivery; delivery state, retries and dead letters remain observable and replay-safe.
- Remote content remains separately namespaced and must pass Backend viewer-specific authorization before it is included in a feed or returned to Flutter.
- The API control plane validates contracts and immutable source revisions; it is not a runtime gateway.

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

Backend is the sole transactional outbox publisher. After its local post transaction commits, it sends the versioned, authorized activity to Federation `POST /internal/v1/activities` using the dedicated Backend-to-Federation bearer. Federation rechecks the canonical actor through the private Backend API, creates the ActivityPub activity and recipient delivery rows durably, then returns HTTP 202. The Federation delivery worker consumes those durable rows; it does not poll Backend's outbox. The signed inbox processor uses leases, crash recovery, bounded retries and dead-letter quarantine. It rechecks local federation consent, applies Follow/Undo to Backend, and persists Create/Update/Delete remote-object projections for Backend-authorized reads. Like/Announce and other unsupported inbound activity types remain quarantined pending their projection contract. The private `GET /internal/v1/worker-status` endpoint reports exactly three implemented flags (`delivery_worker`, `inbox_worker`, `inbox_accept`) only to callers presenting the separate Backend ingress bearer.

## Service contract

- Public ActivityPub ingress and discovery terminate at this service, not at the Flutter client or the public Backend API.
- Federation-to-Backend calls use `BACKEND_INTERNAL_URL` and `BACKEND_INTERNAL_TOKEN` on a private network; the production Data Centre overlay points this to `http://api:8082`, the Backend's Docker-only internal listener (public port `8080` serves liveness and application routes only). This value is the Backend's `FEDERATION_BACKEND_INTERNAL_TOKEN`. Backend-to-Federation ingress uses the separate `FEDERATION_INGRESS_TOKEN`, mapped from Backend's `FEDERATION_INTERNAL_TOKEN`. Both secrets must be independently generated and at least 32 characters. Never reuse either directional credential. Readiness calls the private `GET /internal/v1/federation/readyz` endpoint with the Federation-to-Backend credential.
- Backend owns the local-user lookup and eligibility decision. Federation must not create or infer local accounts from usernames.
- Backend owns post visibility and permissions. Federation may persist remote protocol records but cannot grant local access.
- Activity delivery is asynchronous. Local publishing must not fail merely because a remote instance is unavailable.
- Media bytes remain under Data Centre's B2/R2 and replica/recovery lifecycle; ActivityPub payloads may reference only approved, durable media URLs.

## Run locally

Requirements: Go 1.27.3+ and PostgreSQL.

```sh
cp .env.example .env
go test -race ./...
go run ./cmd/federation-api
```

The HTTP service listens on `:8081` by default.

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
- Both internal feed endpoints require the Backend-to-Federation bearer credential. Backend must supply actor allowlists only after viewer-specific follow, visibility, block, mute and moderation checks.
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

1. Durable inbox processing and Backend activity-application contract.
2. Cross-repository acceptance of Backend's push-based transactional publisher and Federation's durable activity-ingress/recipient queue, including idempotent retries and recovery.
3. Connect the signed delivery worker to the Backend event outbox and remote follower fan-out; add dead-letter inspection/replay.
4. Remote post projection, pagination and canonical visibility enforcement.
5. Cross-repository end-to-end, interoperability, security and load tests.
6. Production routing, telemetry, incident response and controlled rollout.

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
