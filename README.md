# Heron Point member ingest-and-merge service

A backend-only FastAPI and SQLite service for the **synthetic** Quillon exports. The initial dataset is seeded on startup; all member reads and writes use tenant-scoped queries. Golden members can be retrieved by their opaque ID or any contributing source key. A minimal status page is available at /admin.

## Run locally (Python 3.12 recommended)

```sh
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
python -m unittest discover -s tests -v
uvicorn app.main:app --host 0.0.0.0 --port 8000 --no-access-log
```

Open http://localhost:8000/docs or http://localhost:8000/admin. In Swagger, use **Authorize** and enter `synthetic-demo-token`. This publicly documented token is for the synthetic demo only; no real member data is permitted.

```sh
curl http://localhost:8000/healthz
curl http://localhost:8000/readyz
curl -H 'Authorization: Bearer synthetic-demo-token' http://localhost:8000/v1/status
curl -H 'Authorization: Bearer synthetic-demo-token' http://localhost:8000/v1/members/SYN-M-960334
curl -G -H 'Authorization: Bearer synthetic-demo-token' --data-urlencode 'care_manager=Chandra P.' http://localhost:8000/v1/worklist
```

Docker:
```sh
docker build -t heron-point .
docker run --rm -p 8000:8000 -v heron-point-data:/app/var heron-point
```

## Deploy to Railway

Create a public GitHub repository and push this project's commit history. New Railway project → deploy from GitHub repo. Attach a persistent volume at `/app/var` and set `DB_PATH=/app/var/heron.db`. Configure one replica, generate a public HTTPS domain under Networking, and verify /healthz, /readyz and /v1/status. The Dockerfile uses Railway's PORT automatically; startup seeds the seven files safely. Do not put real data or secrets in the public repository. Free hosting may sleep or exhaust usage credits; check the account's usage and keep the service accessible to reviewers.

For non-demo environments, set `TENANT_TOKENS` to a JSON object of tenant IDs mapped to distinct strong tokens (stored in environment secrets), e.g. `{"heron-point":"<random secret>","other":"<different random secret>"}`. Tokens are tenant-scoped service credentials, not user-level RBAC. Do not use the public demo token in production. The service has no account sign-in requirement for health and documentation; the demo token is shown in the admin page for reviewer access.

## API contract

| Method | Path | Notes |
|---|---|---|
| GET | /healthz, /readyz | Unauthenticated liveness/readiness |
| GET | /admin, /docs | Minimal admin and Swagger |
| GET | /v1/status, /metrics | Tenant-scoped JSON counts |
| POST | /v1/ingest | Body: {"documents":[{"kind":"member","document":{...}}]}; kinds member, claim, metadata |
| GET | /v1/members | page, page_size, care_manager |
| POST | /v1/members/search | JSON body: query, optional care_manager, page, page_size; names stay out of URLs |
| GET | /v1/members/{id} | Opaque golden ID or original key |
| GET | /v1/worklist | Required care_manager; eligible open gaps, sorted priority descending |
| GET | /v1/claims/recent, /v1/metadata | Tenant-scoped original export views |
| POST | /v1/outcomes | member_key, outcome, optional logged_at, event_id |
| POST | /v1/members/{id}/outreach | Same outcome body, member_key optional |
| GET | /v1/members/{id}/outreach | Persisted outreach history |

All /v1 endpoints require a bearer token. Outreach outcomes: reached, voicemail, no_answer, wrong_number. An explicit event_id provides retry-safe outreach writes; repeat with identical content returns the existing outcome, changed content returns 409. Without an event_id each request is a new event. A forbidden contact returns 409. Sensitive data is kept out of query parameters and structured application logs (route templates only; access logging disabled).

## Data flow and assumptions

- Read member pages, recent claims and metadata as JSON envelopes. Canonical JSON SHA-256 plus (tenant, event kind, hash) uniqueness prevents replay and overlap double-counting. Events, reconciliation and quarantine run in a single transactional write; repeat of identical events skips rebuilding.
- Group source events by member_key; select best trustworthy record for identity matching. Merge different keys only when normalized surname, birth year, 10-digit phone and exact/approved first-name variant all match. Only the stakeholder-confirmed Kate/Katherine variant is approved; ambiguous pairs stay separate and flagged.
- The exports do not have a general record-update timestamp. Use last_contact_at as a documented event-time proxy for conflicts; this is imperfect for demographic changes. Normalize aware timestamps to UTC. Keep nulls as unknown; prefer newest valid time; use stable content hash to break equal-time conflicts and flag conflicting values. Null never overwrites a known trustworthy field. Invalid/future timestamps never win over trustworthy data. For suspect-only records retain provisional demographics, clear unreliable contact time and flag/quarantine; exclude from outreach.
- Snapshot cutoff is exclusive 2026-12-16T00:00:00Z. Priority = risk_tier × count of open gaps + whole elapsed weeks since last valid contact (floor, clamped 0–12), never contacted = 12. The reference time is the snapshot, advancing to the latest logged outreach event for the tenant to maintain comparable, deterministic scores. Worklist ties sort by opaque ID.
- All source member keys remain searchable. Golden IDs are deterministic from tenant + smallest contributing key. A later merge introducing a lower key can change the opaque ID; source-key lookup and outreach linkage remain valid. Permanent redirects for old opaque IDs are deferred.
- Supplied claims are informational and do not explicitly close CBP/EED. No inferred closure. Closure mapping is intentionally empty until the data owner provides validated codes and evidence.
- Revoked consent and deceased status are conservative safety overrides even if other source values conflict. Unknown consent, pending enrollment, invalid phone, wrong-number outcome, ambiguous identity or unresolved equal-time conflict are also excluded from actionable lists as explicit safety defaults. All records stay retrievable and expose reasons. This is a stricter policy than only excluding revoked members.
- Bad records are quarantined with original payload, hash and reason; valid records continue. Quarantine totals visible in status. Real production quarantine storage needs encryption, restricted access, retention and a review workflow.
- SQLite WAL, one writer and indexed tenant/member/care-manager keys keep this prototype simple; reads and writes are tenant-scoped. No personal email export or names/gaps in URLs. This is not a clinical decision system or production PHI environment.

## Observed data issues and validation

- Five pages contain 115 rows and 115 distinct source keys. Two Kate/Katherine pairs collapse into two golden records, yielding 113 golden records.
- Another pair has matching surname/year/phone but different first names (Lola/Dolores), different managers and consent. Kept separate pending explicit alias confirmation; flagged for review. The current count reflects this conservative decision, not verified real-world identity truth.
- Two contact timestamps occur after the snapshot; both are flagged and quarantined, not used as valid contacts.
- 29 source rows have null last contact; UTC Z, -05:00 and -06:00 offsets appear.
- Four informational claims (A1C-LAB, AWV, FLU) do not establish care-gap closure.
- 12 source rows have revoked consent, 17 unknown consent, three deceased and two pending.
- Initial ingest: 120 accepted objects (115 member events + 4 claims + 1 metadata), 113 golden records, 2 quarantine entries. Identical replay: 0 accepted, 120 replayed; counts unchanged. Tests verify event-time order, UTC offsets, nulls, ambiguous identity, deterministic replay, priority, quarantine, tenant isolation and persisted outreach.

## Scaling architecture note (under 300 words)

At 5M records per tenant, replace SQLite with managed PostgreSQL and partition large event and golden tables by tenant (and time where useful). Use tenant-prefixed unique idempotency constraints, indexed identity blocks, member aliases and worklist indexes. Store raw exports securely in object storage, enqueue page manifests, and consume via bounded worker pools with per-tenant concurrency quotas. Acknowledge messages only after the transaction commits; at-least-once delivery is safe because ingestion deduplicates writes. Use exponential backoff with jitter for transient failures and honor vendor HTTP 429 Retry-After. Route malformed records or repeatedly failed jobs to a dead-letter queue with structured reason codes for controlled replay.

Apply backpressure when queue depth, database latency or downstream saturation crosses thresholds: pause fetchers, reduce workers, and limit outstanding batches. Reconcile only affected identity groups and update materialized worklist scores instead of rebuilding a tenant or filtering all members in memory. Use stable opaque identifiers, indexed aliases and transactional merge/alias updates; serialize conflicting identity blocks. Add tenant isolation policies, separate worker permissions, encryption, audit trails and retention controls. Monitor lag, retry counts, DLQ rates, merge conflicts, database saturation and SLOs without PHI. SQLite gives up multi-writer throughput, horizontal read replicas, distributed coordination, easy online migrations and fine-grained access controls. Moving to PostgreSQL and a queue increases operational complexity but provides durable concurrent ingestion and indexed serving.

## Cut list

Advanced fuzzy matching, manual identity review UI, clinically validated claims mapping, permanent golden-ID redirects, granular RBAC, full audit history and real DLQ workers, cursor pagination, production encryption/retention, distributed workers and Kubernetes. The /metrics endpoint is JSON operational counts, not Prometheus exposition. Startup seeds a fixed snapshot; true live polling and multiple independent source timestamps are deferred. In-memory filtering and full reconciliation are deliberate MVP limits.

## AI usage note

I used ChatGPT during preparation and implementation to assist with architecture, code generation, testing and documentation.

## Stage 3 — Today's 20

Added GET /v1/worklist/today to return up to 20 eligible members per care manager. The existing worklist and member lookup APIs remain unchanged.

The new endpoint adds three points per open gap when fewer than 30 days remain until December 31, 2026, including the deadline day. Members with outreach already logged on the same Wisconsin calendar date are excluded to avoid repeat calls.

The original priority remains available, alongside deadline_boost and adjusted_priority. The optional as_of_date parameter supports deadline testing against current data; it does not reconstruct historical member state.

The view is generated on demand. Scheduled 07:00 publication and frozen daily lists are deferred. Before operational publication, verify readiness, ranking and eligibility. If a regression occurs, revert the Stage 3 commit and redeploy. No database migration is required.