# Backends Processor

Backends processors take a source of backends (from an inventory or another processor) and perform operations such as health checking, metadata enrichment, or filtering.

All durations must be non-negative. Backoff factors must be finite and at least `1`, or zero to select their default. See the [shared validation rules](configuration.md#validation-rules).

## MySQL Processor

The `mysql` processor performs health checks on MySQL backends. It checks for connectivity, read-only status, and replication lag.

```hcl
backends_processor "mysql" "my_db" {
  source = backends_inventory.consul.mysql
  user = "mlb"
  password = "password"
  check_replica = true
  period = "1s"
  // ... timeouts
}
```

- `source` (string, required): The ID of the backend provider to monitor.
- `user` (string, optional): MySQL username for the health check connection.
- `password` (string, optional): MySQL password.
- `check_replica` (boolean, optional): If `true`, the processor will also monitor replication lag and status using `SHOW REPLICA STATUS`. Default: `false`.
- `period` (duration string, optional): Delay after a successful health check cycle, and timeout for each operation attempt (including connection establishment). Must be strictly positive. Default: `1s`.
- `max_period` (duration string, optional): Maximum backoff delay after a failed cycle. The delay starts after the cycle completes; it does not increase operation timeouts. Must be strictly positive. Default: `5s`.
- `backoff_factor` (number, optional): The multiplier used to increase the check interval after a failure. Default: `1.5`.
- `connect_timeout` (duration string, optional): Maximum duration to wait for a connection to the MySQL server to be established. Default: `0s` (OS default).
- `read_timeout` (duration string, optional): Maximum duration to wait for a response from the MySQL server during a check. Default: `0s`.
- `write_timeout` (duration string, optional): Maximum duration to wait for a command to be sent to the MySQL server. Default: `0s`.
- `retry_period` (duration string, optional): Initial delay between retry attempts for transient errors during a health check (e.g. read-only or replica latency status fetching). Must be strictly positive. Default: `100ms`.
- `retry_max_period` (duration string, optional): Maximum delay between retry attempts. Must be strictly positive. Default: `1s`.
- `retry_backoff_factor` (number, optional): Multiplier applied to the delay between retry attempts. Default: `1.5`.
- `retry_max_attempts` (integer, optional): Maximum number of attempts per health check operation before giving up. Must be non-negative; zero selects the default of `3`. Default: `3`.
- `failure_threshold` (integer, optional): Consecutive failed cycles required to change a previously healthy backend to `err`. Must be at least `1`. Default: `1`, preserving immediate exclusion after the first failed cycle. A complete successful cycle resets the counter and restores `ok`. A backend whose first cycle fails is immediately marked `err`, regardless of this threshold.
- `conn_max_lifetime` (duration string, optional): The maximum amount of time a health check connection may be reused before being recreated. Default: `5m`.
- `log_backend_updates` (boolean, optional): If true, logs an INFO message when a backend is added or removed. Default: `false`.

To tolerate failures across spaced cycles rather than retrying each operation within a cycle:

```hcl
retry_max_attempts = 1
failure_threshold = 3
```

Each failed cycle increases the polling delay, including failures below the threshold.
Failed reads preserve their last valid metadata; successful reads are published immediately,
even when a later operation fails. In particular, a confirmed `readonly` change is not delayed
by the failure threshold. When routing through a filter requiring `mysql.status == "ok"`,
a newly discovered backend is not eligible before its first successful cycle. The processor
still publishes unchecked and unhealthy backends; a directly connected balancer does not
enforce this health condition. The SQL pool is retained across failures; the driver manages invalid
connections. Shutdown cancellation does not count as a failed cycle.

Increasing the threshold keeps routing traffic to a potentially unhealthy backend for longer.
The exclusion delay includes operation timeouts, any internal retries, and polling backoff;
it is not simply `failure_threshold * period`. Existing `retry_*` defaults remain unchanged.

### Metadata Provided (`mysql` bucket)

- `backend.meta.mysql.status`: `ok` after a successful cycle, retained while consecutive failures remain below `failure_threshold`; `err` once the threshold is reached or the initial cycle fails.
- `backend.meta.mysql.readonly`: `true` if `@@read_only` is set.
- `backend.meta.mysql.replica_latency`: Replication lag in seconds (if `check_replica` is enabled).
- `backend.meta.mysql.replica_running`: `true` if replication is active (if `check_replica` is enabled).

---

## Redis Processor

The `redis` processor performs health checks on Redis backends and identifies their role (master/slave).

```hcl
backends_processor "redis" "my_redis" {
  source = backends_inventory.static.redis_nodes
  password = "secret_password"
}
```

- `source` (string, required): The ID of the backend provider to monitor.
- `password` (string, optional): Redis password for the health check connection.
- `period` (duration string, optional): How often to perform the health check. Must be strictly positive. Default: `1s`.
- `max_period` (duration string, optional): The maximum duration between checks when backoff is applied. Must be strictly positive. Default: `5s`.
- `backoff_factor` (number, optional): The factor by which the check interval increases on failure. Default: `1.5`.
- `connect_timeout` (duration string, optional): Maximum duration to wait for a TCP connection to the Redis server. Default: `1s`.
- `read_timeout` (duration string, optional): Maximum duration to wait for a response from the Redis server (used for the `ROLE` or `INFO` commands). Default: `1s`.
- `write_timeout` (duration string, optional): Maximum duration to wait for a command to be sent to the Redis server. Default: `1s`.
- `retry_period` (duration string, optional): Initial wait time before retrying a failed health check. Must be strictly positive. Default: `100ms`.
- `retry_max_period` (duration string, optional): Maximum duration between retries when exponential backoff is applied. Must be strictly positive. Default: `1s`.
- `retry_backoff_factor` (number, optional): The factor by which the retry wait time increases on failure. Default: `1.5`.
- `retry_max_attempts` (number, optional): Maximum number of retry attempts before reporting the backend as down. Must be non-negative; zero selects the default of `3`. Default: `3`.
- `log_backend_updates` (boolean, optional): If true, logs an INFO message when a backend is added or removed. Default: `false`.

### Metadata Provided (`redis` bucket)

- `backend.meta.redis.status`: `ok` or `err`.
- `backend.meta.redis.role`: `master`, `slave`, or `unknown`.
- `backend.meta.redis.readonly`: `true` if the node is a slave.
- `backend.meta.redis.connected_slaves`: Number of connected slaves (only for masters).
- `backend.meta.redis.master_link_status`: `up` or `down` (only for slaves).
- `backend.meta.redis.master_sync_in_progress`: `true` if the slave is currently syncing with the master.

---

## Consul KV Processor

The `consul_kv` processor allows fetching additional metadata for backends from Consul's Key-Value store.

```hcl
backends_processor "consul_kv" "weights" {
  source = backends_inventory.consul.mysql
  url = "http://localhost:8500"
  value "weight" {
    consul_key = "server_weights/${backend.meta.consul.node}"
    default = "10"
  }
}
```

- `source` (string, required): The ID of the backend provider.
- `url` (string, required): Absolute HTTP(S) Consul base URL, without query parameters or a fragment.
- `token` (string, optional): An optional Consul ACL token transmitted via the `X-Consul-Token` HTTP header.
- `period` (duration string, optional): The polling period for Consul updates. Must be strictly positive. Default: `500ms`.
- `max_period` (duration string, optional): The maximum polling period when backoff is applied due to errors. Must be strictly positive. Default: `2s`.
- `backoff_factor` (number, optional): The factor by which the polling period increases on error. Default: `1.5`.
- `timeout` (duration string, optional): Maximum duration of one Consul request, including the long poll. Consul is asked to answer within 7/8 of this value (`wait` parameter), so a silent endpoint fails with an error and triggers the backoff instead of hanging. Must be greater than zero. Default: `60s`.
- `log_backend_updates` (boolean, optional): If true, logs an INFO message when a backend is added or removed. Default: `false`.
- `value` (block, required): Defines a KV watch.
    - `id` (label): The non-empty name of the metadata key.
    - `consul_key` (HCL expression): The key to fetch from Consul. You can use `${backend.meta...}` to dynamically build the key.
    - `default` (string): Value used when the key is missing (HTTP 404), both on the first fetch and after deletion of an existing key. A present key with an empty value remains an empty string. Fetch errors retain the current metadata value.

### Metadata Provided (bucket: `consul_kv`)

The processor populates the `consul_kv` bucket with the IDs defined in the `value` blocks. Access it via `backend.meta.consul_kv.<id>`.

---

## Simple Filter Processor

The `simple_filter` processor filters, sorts, and limits a list of backends based on their metadata using HCL expressions.

```hcl
backends_processor "simple_filter" "mysql_slaves" {
  source = backends_processor.mysql.my_db
  condition = (
    backend.meta.mysql.status == "ok"
    && backend.meta.mysql.readonly == true
  )
  sort_by = backend.meta.mysql.replica_latency
  sort_order = "asc"
  limit = 5
}
```

- `source` (string, required): The ID of the backend provider.
- `condition` (HCL expression, required): A boolean expression that must evaluate to `true` for a backend to be included.
- `sort_by` (HCL expression, optional): An expression used to sort the backends.
- `sort_order` (string, optional): `asc` (default) or `desc`, case-insensitive.
- `limit` (number, optional): Non-negative maximum number of backends to return after sorting. Default: `0` (no limit).
- `log_backend_updates` (boolean, optional): If true, logs an INFO message when a backend is added or removed. Default: `false`.

## Metadata Summary

When using `simple_filter` or `wrr` weights, you can access the following metadata buckets:

| Bucket | Key | Provided By | Description |
|---|---|---|---|
| `consul` | `node` | `backends_inventory "consul"` | Consul node name |
| `consul` | `weight` | `backends_inventory "consul"` | Consul service weight |
| `consul` | `tags` | `backends_inventory "consul"` | Set of Consul service tags |
| `mysql` | `status` | `backends_processor "mysql"` | `ok` or `err` |
| `mysql` | `readonly` | `backends_processor "mysql"` | `true` if backend is read-only |
| `mysql` | `replica_latency`| `backends_processor "mysql"` | Replication lag in seconds |
| `mysql` | `replica_running`| `backends_processor "mysql"` | `true` if replication is active |
| `redis` | `status` | `backends_processor "redis"` | `ok` or `err` |
| `redis` | `role` | `backends_processor "redis"` | `master`, `slave`, or `unknown` |
| `redis` | `readonly` | `backends_processor "redis"` | `true` if backend is a slave |
| `redis` | `connected_slaves` | `backends_processor "redis"` | Number of connected slaves |
| `redis` | `master_link_status` | `backends_processor "redis"` | `up` or `down` (for slaves) |
| `redis` | `master_sync_in_progress` | `backends_processor "redis"` | `true` during replication sync |
| `consul_kv`| `<id>` | `backends_processor "consul_kv"`| Value fetched from Consul KV |
