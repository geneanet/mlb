# General Configuration

The MLB configuration file uses the HCL (HashiCorp Configuration Language) format. This document describes the top-level configuration blocks.

## Validation Rules

Use `mlb -config config.hcl -configtest` to check a configuration before starting MLB. Invalid values are reported with an error.

Durations, sizes, and counts must be non-negative. Some options require a strictly positive value; the meaning of zero and any additional constraints are documented with each option.

A successful check does not guarantee that the configured services are reachable or that the required system permissions are available.

## Network Addresses

Most configuration blocks that require a listening address (like `metrics` or `proxy`) support both TCP and Unix domain sockets.

- **TCP**: Specified as `host:port` (e.g., `127.0.0.1:2112`) or `:port` (e.g., `:2112`).
- **Unix Domain Socket**: Specified with the `unix:` prefix followed by the file path (e.g., `unix:/tmp/mlb.sock`).

When using a Unix domain socket, MLB will automatically handle stale socket files by unlinking them if they are not inherited from a parent process during an upgrade.

## Metrics Block

The `metrics` block configures the internal HTTP server used for Prometheus metrics and the built-in dashboard.

```hcl
metrics {
  address = "127.0.0.1:2112"
  enable_pprof = false
  shutdown_timeout = "5s"
}
```

- `address` (string, required): The listening address for the metrics and dashboard server (e.g., `:2112` or `127.0.0.1:2112`).
- `enable_pprof` (boolean, optional): Enables Go runtime profiling endpoints under `/debug/pprof/`. Defaults to `false` for security.
- `shutdown_timeout` (duration string, optional): Maximum graceful HTTP shutdown time; must be positive. Defaults to `5s`. Remaining connections are closed after the deadline.

Metrics are available at `/metrics` in Prometheus format. The dashboard is available at `/dashboard`.
The example binds to loopback only. To expose the server on the network, explicitly configure a non-loopback address; `:2112` binds all interfaces. Restrict access to metrics, the dashboard, and especially pprof endpoints when exposing them.

## System Block

The `system` block configures system-level settings and resource limits.

```hcl
system {
  pid_file = "/var/run/mlb.pid"
  rlimit {
    nofile = 65536
  }
  gomaxprocs = 4
  systemd_notify_ready = true
  systemd_notify_reloading = true
}
```

- `pid_file` (string, optional): Path to a file where MLB will write its process ID.
- `rlimit` (block, optional): Configures resource limits.
    - `nofile` (number, optional): Sets the maximum number of open file descriptors (`RLIMIT_NOFILE`). Defaults to the system's current limit.
- `gomaxprocs` (number, optional): Sets the `GOMAXPROCS` value, which limits the number of operating system threads that can execute user-level Go code simultaneously. Must be non-negative; zero leaves the current runtime setting unchanged.
- `systemd_notify_ready` (boolean, optional): If `true`, MLB will send `SdNotifyReady` to systemd and update the `MAINPID` when it completes initialization. Defaults to `true`.
- `systemd_notify_reloading` (boolean, optional): If `true`, MLB will send `SdNotifyReloading` to systemd when it receives a `SIGHUP` signal to reload configuration. Defaults to `true`.

## HCL Expressions & Functions

Byte-size options accept a number of bytes or a string with a suffix such as `"16kb"` or `"64mb"` (powers of 1024). Negative sizes are rejected. Zero is allowed unless the option requires a strictly positive size.

MLB leverages HCL's powerful expression language for filtering, weights, and dynamic configuration. You can use standard arithmetic, logic, and a set of built-in functions:

- `abs(number)`: Absolute value.
- `ceil(number)`: Smallest integer greater than or equal to number.
- `contains(list, value)`: Returns true if the list contains the value.
- `floor(number)`: Largest integer less than or equal to number.
- `int(value)`: Converts value to an integer.
- `join(separator, list)`: Joins a list of strings.
- `len(value)`: Returns the length of a list, map, or string.
- `max(numbers...)`: Returns the maximum value.
- `min(numbers...)`: Returns the minimum value.
- `parseint(string, base)`: Parses a string into an integer.
- `split(separator, string)`: Splits a string into a list.
- `strlen(string)`: Returns the length of a string.

You can also reference other modules using their IDs, e.g., `backends_inventory.static.my_servers`.
