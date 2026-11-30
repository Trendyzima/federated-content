# Federation dead-letter recovery

The Federation service keeps outbound ActivityPub delivery and inbound activity processing in durable PostgreSQL queues. A transient failure is retried with backoff; an exhausted or permanent failure is retained as a dead letter rather than silently discarded.

## Backend-authenticated operations

All routes below require the existing private Backend service bearer credential (`FederationIngressToken`) and return `Cache-Control: no-store`. They are not public ActivityPub endpoints.

- `GET /internal/v1/worker-status` reports whether delivery, inbox processing and inbox acceptance are enabled, plus current delivery and inbox dead-letter counts.
- `GET /internal/v1/dead-letters?kind=delivery&limit=25` lists outbound dead letters.
- `GET /internal/v1/dead-letters?kind=inbox&limit=25` lists inbound dead letters.
- `POST /internal/v1/dead-letters/delivery/retry` with `{"delivery_id":123}` requeues one outbound dead letter.
- `POST /internal/v1/dead-letters/inbox/retry` with `{"activity_id":"https://remote.example/activities/123"}` requeues one exhausted transient inbound item.

List responses deliberately omit ActivityPub payloads. They expose only identifiers, actor/inbox metadata, attempt counts, timestamps and the bounded last-error string.

## Recovery guarantees

- Only exhausted transient inbox dead letters can be requeued. The durable `permanent_failure` marker keeps signature, identity and policy rejections terminal.
- Existing inbox dead letters created before this marker is installed are conservatively marked non-retryable during the one-time schema upgrade; operators must inspect them rather than risk replaying a permanent rejection.
- Requeue and append-only recovery audit insertion occur in the same database transaction.
- Delivery retry resets the attempt counter and lease, then the normal worker rechecks current Backend actor eligibility and validates the inbox URL before sending.
- Inbox retry resets the attempt counter and lease; the normal worker rechecks local actor eligibility and repeats the durable projection/Backend authorization path.
- Replaying the same delivery or inbox event remains idempotent through the existing ActivityPub activity IDs and unique delivery keys.

A successful requeue means the durable item is pending again, not that the remote server accepted it. Delivery is complete only after the ordinary worker records a successful remote acknowledgement.
