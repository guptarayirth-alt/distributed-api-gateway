# Distributed API Gateway

[![CI](https://github.com/guptarayirth-alt/distributed-api-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/guptarayirth-alt/distributed-api-gateway/actions/workflows/ci.yml)

**One front door for many services: it checks who is calling, limits how much they can call, and counts what they used**

Node.js · Redis (Lua) · PostgreSQL · Docker

By **Rayirth Gupta** ([guptarayirth-alt](https://github.com/guptarayirth-alt))

[At a glance](#at-a-glance) · [The problem](#the-problem) · [How it works](#how-it-works) · [Try it](#try-it) · [Results](#results) · [What happens when things fail](#what-happens-when-things-fail) · [Testing](#testing) · [Timeline](#project-timeline)

## At a glance

| | |
| --- | --- |
| **Problem** | Several servers must enforce one limit per customer, without letting extra requests through |
| **Approach** | Atomic limit checks in a Redis Lua script, batched usage counting, and gateways that keep no important state |
| **Outcome** | 0 over-admissions in 2,500 concurrent attempts, and exact usage totals through 33 forced crashes and restarts |
| **Concepts** | Atomicity, concurrency, idempotency, asynchronous processing, fault tolerance, horizontal scaling |

## The problem

A company that offers an API needs to answer three questions for every request:

1. **Who is this?** Each customer has a secret key.
2. **Are they within their limit?** One customer must not slow everyone else down.
3. **How much did they use?** This is needed for billing.

That is easy with one server. It gets hard when **several gateway servers share the work**:

- Two servers can both see "1 request left" at the same moment and both say yes. The limit is broken.
- Saving usage to a database on every request makes every request slower.
- If a server keeps limits in its own memory, adding a second server doubles everyone's limit.

This project solves all three.

## How it works

```mermaid
flowchart TD
    C[Customers] --> N[nginx: spreads requests]
    N --> G1[Gateway 1]
    N --> G2[Gateway 2]
    N --> G3[Gateway 3]
    G1 & G2 & G3 <-->|keys and limits| R[(Redis)]
    G1 & G2 & G3 --> S[Your services]
    G1 & G2 & G3 -.->|usage, in batches| R
    R -.-> W[Usage worker]
    W -.-> P[(PostgreSQL)]
```

Solid lines happen while the customer waits. Dotted lines happen afterwards.

**What happens to one request**

1. The gateway reads the API key and finds the customer. Redis remembers recent keys, so PostgreSQL is rarely asked.
2. A small script **inside Redis** checks the limit and records the request in one step.
3. If the limit is used up, the customer gets `429` and is told how long to wait.
4. Otherwise the request goes to the right service, and the answer is passed back.
5. The usage is added to a counter in memory. Four times a second the counters are sent on as one batch.

**New to these technologies?** [docs/technology.md](docs/technology.md) explains Redis, Lua, streams, PostgreSQL, nginx and
Docker from the beginning, and how each one works here.

### The three main ideas

**1. Limits that cannot be broken.** Redis runs the [Lua script](src/lua/rate_limit.lua) from start to finish
without doing anything else in between, so two gateways can never both take the last request. The script
handles two limits together: a *token bucket* (a short burst, then a steady rate) and a daily quota.

**2. Usage counting that does not slow requests.** A [batch](src/metering.js) goes to a Redis stream, and a
[worker](src/worker.js) adds it to PostgreSQL. Every batch has an ID that is saved in the same database
transaction, so a batch that is delivered twice is **counted once**.

**3. Gateways that hold nothing important.** Customers, keys, limits and usage live in Redis and PostgreSQL.
Any gateway can answer any request, so you can add or remove gateways at any time.

### Key design decisions

| Decision | Alternative | Why |
| --- | --- | --- |
| Limits in Redis | In each gateway's memory | Three gateways would allow three times the limit |
| Token bucket | Fixed time window | A window allows double the limit around each reset |
| Lua script | Distributed lock | One round trip, and no lock to clean up after a crash |
| Usage in batches | Write on every request | The customer does not wait for a database write |
| Repeat a failed GET, never a POST | Repeat both | A repeated POST could charge someone twice |

## Try it

You need [Docker](https://docs.docker.com/get-docker/). Nothing else.

```bash
git clone https://github.com/guptarayirth-alt/distributed-api-gateway.git
cd distributed-api-gateway
cp .env.example .env          # then change the two values inside
docker compose up --build -d  # 3 gateways, nginx, Redis, PostgreSQL and a worker
docker compose run --rm demo
```

The demo sends 50 requests at the same moment for a customer whose limit is 10:

```
OK   10 passed, 40 were refused with 429
OK   the requests were answered by 3 gateway instances
OK   10 requests counted
OK   the key stopped working at once
```

Want more gateways? Set `EXPECTED_INSTANCES` to 6 in `docker-compose.yml`, then run
`docker compose up -d --scale gateway=6`.

### Use it yourself

```bash
ADMIN='Authorization: Bearer <your ADMIN_TOKEN>'

# send /orders/... to a service
curl -X PUT  localhost:9000/routes  -H "$ADMIN" -d '{"prefix": "/orders", "upstream": "http://echo:3000"}'

# add a customer: bursts of 20, then 5 per second, at most 10000 a day
curl -X POST localhost:9000/tenants -H "$ADMIN" -d '{"name": "Acme", "ratePerSec": 5, "burst": 20, "dailyQuota": 10000}'

# create a key (shown only once), then call the service through the gateway
curl -X POST localhost:9000/tenants/<tenant id>/keys -H "$ADMIN" -d '{}'
curl localhost:8080/orders/42 -H 'x-api-key: <key>'

# see what they used
curl localhost:9000/tenants/<tenant id>/usage -H "$ADMIN"
```

New routes reach every gateway within 5 seconds. All admin calls and settings are in [docs/reference.md](docs/reference.md).

## Results

### Limits: 0 mistakes

50 rounds, each with 50 requests arriving together and a limit of 10. Run it with `npm run bench:race`.

| Limiter | Attempts | Should pass | Let through by mistake |
| --- | ---: | ---: | ---: |
| The usual "read, decide, write" | 2,500 | 500 | **2,000** |
| Lua script (this project) | 2,500 | 500 | **0** |

The test suite repeats this over HTTP with three separate gateway processes, again with no mistakes.

### Usage counting: less waiting

800 requests per second for 15 seconds, 20 customers. Run it with `npm run bench:metering`.

| Set-up | Average | Median | Slowest 1% |
| --- | ---: | ---: | ---: |
| Service without a gateway | 0.5 ms | under 1 ms | 8 ms |
| Gateway, usage saved during the request | 5.7 ms | 5 ms | 21 ms |
| **Gateway, usage in batches (this project)** | **3.3 ms** | **3 ms** | **17 ms** |

These numbers come from one run on a small 2-core machine that also ran Redis, PostgreSQL and the load
generator. Compare the rows with each other; your own numbers will differ.

## What happens when things fail

Each row is checked by an automatic test.

| Problem | Result |
| --- | --- |
| A gateway crashes | The others carry on, and limits are remembered |
| Redis is down | Your choice. `closed`: refuse requests, so limits are never broken. `local`: each gateway allows its share of the rate from memory |
| PostgreSQL is down for a while | Usage waits in Redis and is added later |
| PostgreSQL is down for the gateways | Customers seen in the last 30 seconds are still served. Others get a clear `503` |
| No worker is running for days | Usage waits in the gateways' memory before Redis can fill up |
| Redis is frozen and does not answer | Requests get a quick `503` instead of hanging |
| A worker crashes halfway | Another worker takes over its batches, and nothing is counted twice |
| A service is slow or down | The customer gets a clear `504` or `502` |
| A gateway shuts down normally | It finishes its requests and sends its last counts |

## Testing

**62 automatic tests** use a real Redis, a real PostgreSQL and separate gateway processes:

- 6,000 random requests, compared step by step with a second, independent version of the limit rules
- 8 connections at full speed, which never get more than the limit allows
- hostile callers: hidden requests, fake headers, contradictory lengths, encoded `..`
- broken services: nonsense answers, stalls, connections that close at the worst moment
- outages of Redis, PostgreSQL, workers and gateways

```bash
npm ci && npm test   # needs redis-server and PostgreSQL installed
```

**The chaos test** (`npm run chaos`) kills parts of the system while customers keep calling. In 60 seconds it killed 19 workers,
replaced 10 gateways and restarted Redis 4 times. Afterwards the books were still exact:

| Check | Expected | Found |
| --- | ---: | ---: |
| Usage counted, customer without a limit | 65,806 | 65,806 |
| Usage counted, customer with a limit | 2,426 | 2,426 |
| Requests allowed by the limit | at most 2,620 | 2,426 |

**Long run:** 1.37 million requests in 160 seconds through one gateway, with no failures. Memory stayed at about 122 MB.

## Security

- Only a hash of each API key is stored. The key is shown once.
- Services never see the customer's key. They get `x-tenant-id`, which customers cannot fake, also not with look-alike names.
- A caller cannot hide a second request inside the first (*request smuggling*), or use `..` to leave a route.
- A revoked key stops working immediately, on every gateway.
- The admin port is open only to the computer that runs Docker.

## Limits of this project

- If a gateway is *killed*, it loses the usage counts it has not sent yet, normally a quarter of a second.
- If Redis crashes, it can forget about the last second of requests.
- In `local` mode the daily quota is not checked while Redis is down.
- There is one Redis and one PostgreSQL. A large company would run spare copies of both.
- There is no HTTPS here. Put it on nginx or your cloud load balancer.

## Project timeline

| When | What happened |
| --- | --- |
| **May to June 2026** | I built the original gateway: Lua rate limits, batched usage counting and shared state |
| **December 2026** | Rebuilt as this repository, with failure handling, automatic tests and a Docker demo |

All results on this page were measured on this version.

## Explore the code

| File | What it does |
| --- | --- |
| [`src/gateway.js`](src/gateway.js) | The path of one request |
| [`src/lua/rate_limit.lua`](src/lua/rate_limit.lua) | The limit check inside Redis |
| [`src/tenants.js`](src/tenants.js) | Finds the customer for a key |
| [`src/proxy.js`](src/proxy.js) | Passes requests to services and handles their failures |
| [`src/metering.js`](src/metering.js), [`src/worker.js`](src/worker.js) | Usage counting |
| [`src/admin.js`](src/admin.js) | Customers, keys, routes, usage, health and metrics |
| [`migrations/`](migrations/) | Database tables |
| [`test/`](test/), [`bench/`](bench/) | Tests and measurements |
