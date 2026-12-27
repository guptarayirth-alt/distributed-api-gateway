# The technology, explained

[Back to the front page](../README.md)

What each part is, how it works inside, and why this project uses it.

## The journey of one request

```mermaid
sequenceDiagram
    participant C as Customer
    participant N as nginx
    participant G as Gateway (Node.js)
    participant R as Redis
    participant S as Your service
    participant W as Worker
    participant P as PostgreSQL
    C->>N: GET /orders/42 with an API key
    N->>G: passes it to one of the gateways
    G->>R: whose key is this?
    R-->>G: Acme, 5 per second, burst 20
    G->>R: run the limit script
    R-->>G: allowed, 19 left
    G->>S: GET /42, with x-tenant-id
    S-->>G: answer
    G-->>C: answer, with the number of requests left
    Note over G: adds 1 to a counter in memory
    G--)R: every 250 ms: one batch of counters
    W->>R: any new batches?
    W->>P: add them to the totals
```

The customer waits only for the first part. Everything after the answer happens in the background.

## Node.js: the gateway itself

**How it works.** Node.js runs your JavaScript on one thread with an *event loop*. When a request has to wait for Redis or a
service, Node does not sit still. It puts that request aside and works on others, and comes back when the answer arrives.

**Why here.** A gateway spends nearly all its time waiting for other computers. One Node process can hold thousands of open
requests without a thread for each.

**Streams.** Bodies are passed on piece by piece with `pipe`, never loaded completely. If the receiver is slow, the pipe tells
the sender to pause. This is called *backpressure*.

**Keep-alive.** Opening a connection takes time, so the gateway keeps connections to your services open and uses them again.

Code: [`src/gateway.js`](../src/gateway.js), [`src/proxy.js`](../src/proxy.js)

## Redis: shared, very fast memory

**How it works.** Redis keeps data in memory, so an answer usually takes well under a millisecond. It runs commands **one at a
time**, in a single line. This project uses it for three things:

| What | Redis type | Example |
| --- | --- | --- |
| Known API keys | String with an expiry time | `gw:key:<hash>` disappears after 30 seconds |
| Limits | Hash (a small table) | `gw:rl:{tenant}` holds tokens, time, day, used |
| Usage on its way to PostgreSQL | Stream (a list that remembers who has read what) | `gw:usage` |

**Why here.** All gateways must see the same limits at once. If each kept its own, three gateways would allow three times as much.

## Lua: a decision that cannot be interrupted

**The problem.** The obvious way takes three steps: read the count, decide, write the new count. Between reading and writing,
another gateway can read the same old number. Both say yes. This is a *race condition*.

**The solution.** Redis can run a small Lua program inside itself. While it runs, nothing else does. Reading, deciding and
writing become one step that cannot be split: it is *atomic*.

**The token bucket.** Picture a bucket with room for 20 tokens. Each request takes one. Every second 5 new ones drop in, up to 20
again. An empty bucket means `429 Too Many Requests`. This allows short bursts but limits the steady rate.

The script does not need a timer to add tokens. It looks at how long ago the last request was and works out how many have
arrived since. It uses the clock of Redis, because the clocks of several gateways never agree exactly.

Code: [`src/lua/rate_limit.lua`](../src/lua/rate_limit.lua)

## Redis Streams and the worker: counting in the background

**How it works.** A stream is like a conveyor belt. Gateways put batches on it. Workers form a *consumer group*: each batch goes to
one worker, and stays marked as "in progress" until that worker confirms it. If the worker dies, another one takes the batch over.

**The catch.** A worker can save a batch and die just before confirming it. The batch is then delivered **again**. This is called
*at-least-once* delivery.

**The solution.** Every batch has a unique ID. The worker saves the ID and the totals in one database transaction. If the ID is
already there, it skips the batch. Delivered twice, counted once: this is called *idempotent*.

Code: [`src/metering.js`](../src/metering.js), [`src/worker.js`](../src/worker.js)

## PostgreSQL: the permanent record

**How it works.** PostgreSQL stores tables on disk. A *transaction* groups several changes, so that either all of them happen or
none, even if the power fails in the middle.

**Why here.** Customers, keys, routes and usage totals must never be lost, and the usage totals are what you would bill from.
Redis is the fast helper, PostgreSQL is the truth.

**UPSERT.** `INSERT ... ON CONFLICT DO UPDATE` adds to a total if the row exists and creates it if not, in one safe step.

Code: [`migrations/001_init.sql`](../migrations/001_init.sql)

## nginx: sharing the work

nginx receives every request first and passes it to the gateways in turn. If one does not answer, it tries another. Because
the gateways keep nothing important themselves, it does not matter which one gets a request. This is called *stateless*, and it is
what makes it possible to add more of them: *horizontal scaling*.

Code: [`deploy/nginx.conf`](../deploy/nginx.conf)

## Docker: the same everywhere

A container packs a program together with everything it needs. Docker Compose starts all nine containers with one command, in the
right order: first the databases, then the tables, then the gateways when the databases are ready, and nginx last.

Code: [`Dockerfile`](../Dockerfile), [`docker-compose.yml`](../docker-compose.yml)

## SHA-256: keys that cannot be stolen from the database

A *hash* turns a key into a fixed fingerprint. It is easy to calculate and practically impossible to reverse. Only the fingerprint
is stored, so a stolen database contains no usable keys.

Passwords need a deliberately *slow* hash, because people choose guessable ones. These keys are 256 random bits, which nobody can
guess, so a fast hash is enough.

## Good questions to be ready for

**What if Redis goes down?**
You choose. `closed` refuses requests, so limits are never broken. `local` keeps serving, and each gateway allows its share from memory.

**Why not save usage directly in PostgreSQL?**
It made each request about 70% slower in the measurement on the front page, and every request would then depend on the database.

**Can usage be lost?**
Yes, one case: a gateway that is *killed* loses what it has not sent yet, normally a quarter of a second. A normal shutdown loses nothing.

**Why a token bucket and not "100 per minute"?**
With a fixed minute, a customer can send 100 at 11:59:59 and 100 more at 12:00:00. That is 200 in two seconds.

**What limits the size of this system?**
Redis, because every request asks it. The next step would be Redis Cluster. The keys are already named for it: the `{tenant}` part
keeps one customer's data on one machine.
