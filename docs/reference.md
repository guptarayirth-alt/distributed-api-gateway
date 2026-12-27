# Reference

[Back to the front page](../README.md)

## Admin API

Port 9000. Send `Authorization: Bearer <ADMIN_TOKEN>` and JSON bodies.

| Call | What it does | Body |
| --- | --- | --- |
| `POST /tenants` | Add a customer | `name`, `ratePerSec` (10), `burst` (20), `dailyQuota` (0 = none) |
| `GET /tenants` | List customers | |
| `PATCH /tenants/:id` | Change limits, or switch off with `"active": false` | any of `ratePerSec`, `burst`, `dailyQuota`, `active` |
| `POST /tenants/:id/keys` | Create an API key, shown once | `label` |
| `DELETE /keys/:id` | Revoke a key | |
| `PUT /routes` | Add or change a route | `prefix`, `upstream`, `stripPrefix` (true), `timeoutMs` (10000): longest time without any progress |
| `GET /routes` | List routes | |
| `GET /tenants/:id/usage?from=&to=` | Usage per hour, the last 24 hours by default | |

These need no token: `GET /healthz` (running), `GET /readyz` (able to serve) and `GET /metrics` (for Prometheus).

## Answers from the gateway

| Status | Code | Meaning |
| --- | --- | --- |
| 400 | `bad_path`, `bad_request` | The path is not valid |
| 401 | `missing_key`, `invalid_key` | No key, or a wrong, revoked or switched-off key |
| 404 | `no_route` | No service is registered for the path |
| 413 | `body_too_large` | The request is larger than `MAX_BODY_BYTES` |
| 429 | `rate_limited`, `quota_exceeded` | Over the limit. `retry-after` says how many seconds to wait |
| 502, 504 | `upstream_unavailable`, `upstream_invalid`, `upstream_timeout` | The service is down, sends nonsense or is too slow |
| 503 | `limiter_unavailable`, `auth_unavailable` | Redis or PostgreSQL cannot be reached |

Every answer has `x-request-id` and `x-gateway-instance`. Accepted requests also have `x-ratelimit-limit` and
`x-ratelimit-remaining`, plus `x-quota-limit` and `x-quota-remaining` when there is a quota.

Usage counts requests that were passed to a service, including ones where the service failed. Refused requests are
not counted as usage. They appear in `/metrics`.

## Settings

| Variable | Default | Meaning |
| --- | --- | --- |
| `ADMIN_TOKEN` | required | Password for the admin API |
| `REDIS_URL`, `DATABASE_URL` | local servers | Connections |
| `PORT`, `ADMIN_PORT` | 8080, 9000 | |
| `RATE_LIMIT_FAIL_MODE` | `closed` | `closed` or `local`: what to do when Redis is down |
| `EXPECTED_INSTANCES` | 3 | Used by `local` mode to divide the limit |
| `REDIS_TIMEOUT_MS` | 250 | How long a request waits for Redis |
| `KEY_CACHE_TTL_SEC` | 30 | How long Redis remembers a key lookup |
| `ROUTE_REFRESH_MS` | 5000 | How often gateways read the routes |
| `METER_FLUSH_MS` | 250 | How often usage is sent |
| `METER_MAX_ROWS` | 10000 | Memory limit for usage that is waiting |
| `METER_MAX_BACKLOG` | 50000 | Batches in Redis before gateways hold usage back |
| `MAX_BODY_BYTES` | 10485760 | Largest request body |
| `TRUST_PROXY` | `false` | Set to `true` only behind a proxy that sets `X-Forwarded-For` |
| `WORKER_BATCH` | 100 | Batches per database transaction |
| `WORKER_CLAIM_IDLE_MS` | 30000 | When a worker takes over another's unfinished batches |
