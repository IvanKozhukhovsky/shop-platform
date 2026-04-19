# PostgreSQL: scaling and connection pools

## Current layout

All services share one PostgreSQL instance with **separate schemas** (`auth`, `catalog`, `inventory`, `orders`, `payments`, `notifications`, `reporting`). This is ideal for local development; in production it becomes a single scaling and failure domain.

## Read replicas

1. Provision a **streaming replica** (managed Postgres usually exposes a read-only endpoint).
2. Point read-heavy workloads at the replica URL:
   - **Catalog** product listing and **reporting** aggregates are natural read paths.
3. Keep **writes** (orders, payments, outbox) on the primary. Use `target_session_attrs=primary` in the primary URL if using libpq-style URLs.

Optional env split (implementation pattern):

- `DATABASE_URL` — primary (writes)
- `DATABASE_READ_URL` — replica (reads); fall back to `DATABASE_URL` when unset.

## Splitting databases

Move critical domains to dedicated instances when CPU, I/O, or blast radius require it:

1. **Orders + payments** (transactional) on one cluster.
2. **Catalog + reporting** on another with read replicas for search and dashboards.

Use separate connection strings per service in Kubernetes secrets.

## Connection pool limits (implemented)

All `pgxpool` services honor:

| Variable | Meaning |
|----------|---------|
| `DB_POOL_MAX_CONNS` | Hard cap on open connections per pod |
| `DB_POOL_MIN_CONNS` | Warm connections |
| `DB_POOL_MAX_CONN_IDLE_TIME` | e.g. `30m` |
| `DB_POOL_MAX_CONN_LIFETIME` | e.g. `1h` — recycle connections after rolling DB credentials |

**Sizing:** if each pod uses `DB_POOL_MAX_CONNS=N` and you run `R` replicas across `S` stateless services hitting the same DB, worst-case open connections is on the order of `S * R * N`. Keep total below Postgres `max_connections` minus admin reserve.

Example Kubernetes snippet (orders-service):

```yaml
env:
  - name: DB_POOL_MAX_CONNS
    value: "20"
  - name: DB_POOL_MIN_CONNS
    value: "2"
```
