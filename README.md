# Event-Driven E-Commerce Backend

[![CI](https://github.com/MITRAKER/event-driven-ecommerce/actions/workflows/ci.yml/badge.svg)](https://github.com/MITRAKER/event-driven-ecommerce/actions/workflows/ci.yml)
[![CodeQL](https://github.com/MITRAKER/event-driven-ecommerce/actions/workflows/codeql.yml/badge.svg)](https://github.com/MITRAKER/event-driven-ecommerce/actions/workflows/codeql.yml)
[![Coding standard: NASA/JPL Power of Ten](https://img.shields.io/badge/coding%20standard-NASA%2FJPL%20Power%20of%20Ten-0B3D91)](docs/CODING_STANDARD.md)
[![TypeScript: strict](https://img.shields.io/badge/TypeScript-strict-3178C6?logo=typescript&logoColor=white)](tsconfig.base.json)
[![Node.js >= 26](https://img.shields.io/badge/node-%3E%3D26-339933?logo=node.js&logoColor=white)](.nvmrc)
[![Conventional Commits](https://img.shields.io/badge/Conventional%20Commits-1.0.0-fe5196?logo=conventionalcommits&logoColor=white)](https://www.conventionalcommits.org)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A small online-shop backend where microservices talk **only through Kafka events**. It's built to show the patterns that make event-driven systems reliable: the **transactional outbox**, **idempotent consumers**, a **choreographed saga with compensation**, a **CQRS read model**, and **retries with a dead-letter topic**. The code follows an adapted version of NASA/JPL's **"Power of Ten"** rules for safety-critical code, enforced by the compiler, the linter and CI.

**Stack:** TypeScript · NestJS · Kafka (Redpanda) · PostgreSQL · Docker Compose · Jest · GitHub Actions

> 📘 New to these patterns? [`LEARNING.md`](LEARNING.md) explains every step: what was built, why, and exercises to try.

> **Why it's built this way:** [the story behind the build](#the-story-behind-the-build)
> covers the thinking, the tools I chose and the ones I passed on, and what I learned.

## Architecture

```mermaid
flowchart LR
  client([Client]) -- POST /orders --> order[order-service]
  order -- OrderCreated --> K[(Kafka)]
  K -- OrderCreated --> inv[inventory-service]
  inv -- InventoryReserved / Rejected --> K
  K -- InventoryReserved --> pay[payment-service]
  pay -- PaymentSucceeded / Failed --> K
  K -- inventory + payment results --> order
  order -- OrderConfirmed / Cancelled --> K
  K -- OrderCancelled: release stock --> inv
  K -- all events --> query[order-query-service]
  client -- GET /orders/:id --> query

  order --- odb[(orders DB)]
  inv --- idb[(inventory DB)]
  pay --- pdb[(payments DB)]
  query --- qdb[(read model DB)]
```

| Service             | Port | Owns                                   | Listens to          | Publishes                                    |
| ------------------- | ---- | -------------------------------------- | ------------------- | -------------------------------------------- |
| order-service       | 3001 | orders                                 | inventory, payments | OrderCreated, OrderConfirmed, OrderCancelled |
| inventory-service   | 3002 | products (stock, prices), reservations | orders              | InventoryReserved, InventoryRejected         |
| payment-service     | 3003 | payments                               | inventory           | PaymentSucceeded, PaymentFailed              |
| order-query-service | 3004 | order_view (read model)                | everything          | nothing                                      |

Every service also answers `GET /health`, which checks its database.

## Patterns implemented

| Pattern                             | Where                                                  | Problem it solves                                                                                                         |
| ----------------------------------- | ------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------- |
| Transactional outbox                | `packages/messaging/src/outbox.*`                      | Saving to the DB and publishing to Kafka can't be atomic (the dual-write problem)                                         |
| Idempotent consumer (inbox)         | `packages/messaging/src/inbox.ts`, `event.consumer.ts` | At-least-once delivery means duplicates. Processing each `eventId` once per service gives effectively-once processing     |
| Choreographed saga and compensation | `services/*/src/**/*consumer.ts`                       | No distributed transactions across services. Failures are undone by releasing stock                                       |
| CQRS read model                     | `services/order-query-service`                         | One fast, join-free view built from three services' events, rebuildable by replay                                         |
| Order-independent projection        | `order-query-service/src/projection.ts`                | Kafka orders messages only within a partition, and the view must not depend on arrival order                              |
| Retry, backoff and DLQ              | `packages/messaging/src/retry.ts`, `errors.ts`         | Outages are retried and redelivered, never dead-lettered. Poison messages are parked in `<topic>.dlq` instead of blocking |
| Pessimistic locking                 | inventory `FOR UPDATE` in sku order                    | Two orders can't buy the last item, and reserve and release can't deadlock                                                |
| Server-side price check             | inventory catalog (`002_add_prices.sql`)               | A client can't choose its own price: orders with tampered prices are rejected                                             |
| Parse at the boundary               | `packages/contracts/src/parse-event.ts`, DTOs, config  | Untrusted input (Kafka messages, HTTP bodies, env vars) is checked once and typed from then on                            |
| Functional core / imperative shell  | `nextState`, `decideReservation`, `charge`, `project`  | Business rules are pure functions that are easy to test                                                                   |

## Run it

```bash
docker compose up -d --build --wait   # Kafka, Postgres, Redpanda Console and all 4 services, healthy
npm run test:e2e                      # end-to-end checks against the running system
```

Then try it:

```bash
# confirmed
curl -X POST localhost:3001/orders -H 'content-type: application/json' \
  -d '{"customerId":"c-1","items":[{"sku":"BOOK","quantity":1,"unitPriceCents":4500}]}'
# payment declined (over $1,000), so the order is cancelled and stock is released
curl -X POST localhost:3001/orders -H 'content-type: application/json' \
  -d '{"customerId":"c-1","items":[{"sku":"LAPTOP","quantity":1,"unitPriceCents":150000}]}'
# tampered price: the inventory service owns the catalog, so the order is cancelled
curl -X POST localhost:3001/orders -H 'content-type: application/json' \
  -d '{"customerId":"c-1","items":[{"sku":"LAPTOP","quantity":1,"unitPriceCents":1}]}'

curl localhost:3004/orders/<orderId>      # status + event timeline
curl localhost:3004/customers/c-1/orders
curl localhost:3004/stats
curl localhost:3002/products              # stock and prices
```

Watch the events live in Redpanda Console at http://localhost:8080.

**Develop locally** (infrastructure in Docker, services on your machine):

```bash
docker compose up -d redpanda redpanda-console postgres
npm ci && npm run build
npm run start:order | start:inventory | start:payment | start:query   # one terminal each
npm run check                                                          # every quality gate, like CI
```

## Quality and CI/CD

The repository is set up the way a professional team would run it:

- **Coding standard:** the NASA/JPL "Power of Ten" rules adapted to TypeScript: no recursion, bounded loops and retries, small functions, runtime assertions (`invariant()`), every input parsed at the boundary, zero warnings. [`docs/CODING_STANDARD.md`](docs/CODING_STANDARD.md) explains each rule and what enforces it.
- **Static analysis:** the strictest TypeScript settings (`noUncheckedIndexedAccess`, `exactOptionalPropertyTypes`, ...) and type-aware ESLint (`strictTypeChecked`) plus the JPL rules and a custom no-recursion rule, all with `--max-warnings 0`.
- **Tests:** Jest unit tests across every workspace with coverage thresholds that fail the build, and a black-box end-to-end test against the real system in Docker.
- **CI on every pull request:** format, build, lint, type-check, tests with coverage, a Conventional PR title, hadolint, gitleaks, `npm audit`, dependency review, CodeQL (also daily), and the end-to-end test.
- **Releases:** [release-please](https://github.com/googleapis/release-please) turns Conventional Commits into a release PR with the version bump and [`CHANGELOG.md`](CHANGELOG.md). Merging it tags the release and publishes the four service images to GitHub Container Registry.
- **Maintenance:** Dependabot opens weekly update PRs. Git hooks (husky, lint-staged, commitlint) run the fast checks before each commit.

## Project layout

```
packages/contracts     event types, parseEvent(), invariant(), Limits
packages/messaging     outbox, inbox, consumer base class, retry and DLQ, config, DB and Kafka wiring
services/*             the four services (each with its own migrations/)
contracts/events       envelope JSON schema and event catalog
tests/e2e              black-box end-to-end test (used in CI)
tools/eslint-rules     custom ESLint rule (no recursion)
docs                   coding standard
.github                CI/CD workflows, Dependabot, issue forms, PR template
```

## The story behind the build

### Why I built it

"Split the monolith into microservices" sounds simple until an order has to
reserve stock, charge a card and confirm itself across three services with
three databases and no shared transaction. Messages arrive twice, arrive out
of order, or never arrive because a service crashed between saving and
publishing. I built this shop backend to learn the patterns that make
event-driven systems reliable anyway, and to be able to explain each one.

### How I thought about it

**Contracts first, code second.** Events are the public API between
services, so I wrote them down before any service existed, in a shared
`@shop/contracts` package. Every event carries the same envelope: an
`eventId` for deduplication, a `version` for change, the order id as the
Kafka key (so one order's events stay in order), and correlation ids to trace
a chain across services.

Then I added one pattern per step, each a lesson in
[LEARNING.md](LEARNING.md): the transactional outbox, the saga with
compensation, the CQRS read model, retries with a dead-letter topic, and
finally the engineering standards. **Each service owns its data**: the
inventory service never reads the orders table, it learns about orders from
events.

### The tools I chose, and the ones I didn't

| Need                   | I chose                                                                       | I passed on                                                                                      | Why                                                                                                                                                                                                                                                        |
| ---------------------- | ----------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Message broker         | Kafka, run locally as Redpanda                                                | Running Apache Kafka itself on a laptop                                                          | Redpanda is Kafka-compatible and a single binary with no ZooKeeper, so it is much lighter, and the code uses normal Kafka clients, so everything carries over to Kafka                                                                                     |
| Saving and publishing  | The transactional outbox, relayed with `FOR UPDATE SKIP LOCKED`               | Writing to the database and Kafka separately; Debezium change data capture; "listen to yourself" | Two writes to two systems can't be atomic (the dual-write problem). The outbox row is written in the same transaction as the order. CDC has lower latency but is one more system to run; listening to yourself means the API can't read back its own write |
| Across services        | A choreographed saga with compensating actions                                | Two-phase commit, an orchestrator such as Temporal                                               | Two-phase commit is slow and fragile, and Kafka doesn't support it. With three or four steps, choreography stays simple; an orchestrator pays off when a flow has many steps, branches or timeouts                                                         |
| Duplicates             | Idempotent consumers with an inbox of processed `eventId`s                    | Exactly-once delivery                                                                            | You can't get exactly-once for free across two systems. Producers may duplicate; consumers must be idempotent                                                                                                                                              |
| Reads                  | A CQRS read model built from every service's events, order-independent        | Joining across services at read time                                                             | One fast, join-free view that can be rebuilt by replaying events. Kafka orders messages only within a partition, so the projection must give the same result in any arrival order                                                                          |
| Failures               | In-consumer retries with backoff, and a dead-letter topic for poison messages | Retry topics (`orders.retry.1m` and so on)                                                       | Simpler, at the cost of holding up a partition for a few hundred milliseconds. An outage is retried and redelivered, never dead-lettered                                                                                                                   |
| Database access        | Plain SQL                                                                     | An ORM (Prisma, TypeORM)                                                                         | Seeing the exact `BEGIN / INSERT / INSERT / COMMIT` makes the outbox pattern obvious                                                                                                                                                                       |
| Framework and language | NestJS and strict TypeScript                                                  |                                                                                                  | The shared contracts package means a changed payload shows every place that breaks at compile time                                                                                                                                                         |
| Releases               | release-please from Conventional Commits                                      |                                                                                                  | Versions and the changelog follow from the commit history                                                                                                                                                                                                  |

### Trade-offs I accepted

- **Eventual consistency.** Right after `POST /orders`, the read model may not
  have the order yet, so the API answers `202 Accepted` and the read side says
  "may not be projected yet" instead of pretending.
- **Dead-lettering breaks per-key ordering.** The state machine and the
  projection ignore events that don't apply, which is why skipping is safe
  here. Some teams stop the partition instead when ordering is critical.
- **I turned off kafkajs's idempotent producer.** It expects unlimited
  retries, and every retry loop here is bounded. Nothing is lost: unsent rows
  stay in the outbox, and consumers deduplicate anyway.
- **One Postgres with four databases** simulates four database servers on a
  laptop.

### What I learned

- **Passing tests aren't the finish line.** A review after every test passed
  found eleven real bugs, including price tampering (a client could buy a
  laptop for one cent), a deadlock in the compensation, a lost update in the
  read model, and a coverage gate that measured zero lines and passed anyway.
  A second review found five more. Now I make every safety net fail once on
  purpose, to prove it can.
- **Classify failures before handling them.** Permanent, infrastructure and
  unknown failures need different handling. Before I split them, a 10-second
  database restart sent healthy events to the dead-letter topic.
- **Ordering is a property you have to test.** A test replays the same events
  in four orders and expects the same view. It caught a reservation arriving
  after a cancel showing as reserved.

### Skills this project shows

**Hard skills:** event-driven architecture, Kafka (partitions, keys,
consumer groups, at-least-once delivery), the transactional outbox, sagas
and compensation, idempotent consumers, CQRS, retries and dead-letter topics,
PostgreSQL (row locks, `SKIP LOCKED`, advisory-locked migrations), NestJS,
TypeScript with the strictest compiler settings, ESLint with a custom
NASA/JPL rule set, Jest, Docker Compose end-to-end tests, CI/CD with GitHub
Actions, CodeQL and release-please.

**Soft skills:** designing the conversation between teams before writing
code, explaining distributed-systems trade-offs in plain words, treating a
review's findings as lessons, and fixing forward in public (when the first
release broke the build, I shipped 0.1.1 instead of moving the tag).

I built this with Claude Code as a pair programmer. I set the direction, made
the design calls, reviewed every change and held it to the checks above.

## Contributing

See [`CONTRIBUTING.md`](CONTRIBUTING.md) for setup, the quality gates and the commit convention. Please follow the [Code of Conduct](CODE_OF_CONDUCT.md), and report security issues privately as described in [`SECURITY.md`](SECURITY.md).

## License

[MIT](LICENSE)
