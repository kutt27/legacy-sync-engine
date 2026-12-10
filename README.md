# legacy-sync-engine

Bi-Directional Legacy Sync Engine Real-time sync between a modern and a ~20-year-old on-prem SQL database with conflict resolution.

Solving:
- Change detection without wrecking a legacy system performance.
- Bi-directional infinite loop problem
- conflict resolution and consistency
- Networking on on-prem constraints
- How all solved with semantic index to produce sub-second latency from on-prem database

Simulation constraints setting before the project:
1. Legacy system: Microsoft SQL Server (2008 / 2012)
2. Kafka 
3. Case study + runnable demo using docker compose

**Project Details**
---
- I used a single bi-directional gRPC stream (rpc SyncStream(stream ClientMessage) returns (stream ServerMessage)). This allows the on-prem agent to punch outbound through corporate firewalls once and maintain a long-lived multiplexed tunnel for both upstream push and downstream pull.
- 

---

## Repository layout

| Path | Purpose |
| --- | --- |
| `proto/sync/v1/sync.proto` | Wire protocol: one bi-directional `SyncStream` RPC. |
| `cmd/gateway` | Terminates agent streams, authenticates, resumes, acks. |
| `cmd/agent` | On-prem: polls legacy SQL Server, applies downstream changes. |
| `cmd/synccore` | Modern side: semantic index, conflict engine, Postgres materializer. |
| `cmd/migrate` | Idempotent schema loader for MSSQL and Postgres. |
| `internal/` | Shared packages (config, observability, semantic, legacy, merge, ...). |
| `migrations/legacy` | T-SQL: business tables, `rowversion` watermarks, delete triggers. |
| `migrations/modern` | Postgres: canonical tables, outbox, sync ledgers. |
| `deploy/compose` | Docker Compose stack (MSSQL, Postgres, Kafka, services). |
| `docs/` | Case study and architecture notes. |

## Getting started

```bash
make proto      # regenerate protobuf stubs (requires buf)
make up         # build and start MSSQL, Postgres, Kafka, gateway, synccore, agent
make wait       # block until every service is healthy
make test       # unit tests
make down       # stop
make reset      # stop and delete data volumes
```

Service endpoints: gateway gRPC `:9090`, gateway metrics `:8081`, synccore `:8082`,
agent `:8083`, MSSQL `:1433`, Postgres `:5432`, Kafka `:9092`.

### Simulation notes

Microsoft publishes no SQL Server 2008/2012 container images, so the legacy side runs SQL Server 2019
pinned to `COMPATIBILITY_LEVEL = 110` (SQL Server 2012 semantics). All schema and queries stay within
2008/2012 T-SQL. Change capture uses an indexed `rowversion` watermark plus `AFTER DELETE` triggers
writing to an append-only journal; both are the only intrusions into the legacy schema.

## Status

| Milestone | State |
| --- | --- |
| M0 foundations: proto, module, compose skeleton, health/metrics, CI | done |
| M1 legacy capture: poller, delete journal, snapshot bootstrap | done |
| M2 transport: resume, spool, gateway Kafka produce | next |
| M3 modern materializer + semantic index + dedup | pending |
| M4 reverse direction + loop prevention | pending |
| M5 conflict resolution | pending |
| M6 resilience, observability, demo scenarios | pending |
| M7 case study | pending |

Verified end to end: the agent snapshots the seeded tables (8 rows), then pushes a live `INSERT`
and a trigger-journaled `DELETE` to the gateway, which acks them.


