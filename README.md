# `cpgd` — Open-Source Freestanding C Page-Store Daemon

`cpgd` is the open-source, freestanding C11/POSIX reference page-store daemon extracted from `forks-world/forkpg` (`contrib/pagestore`).

It provides COW branching, LSM image-layer tiering, WAL shipping & indexing, retention pinning, bounded compaction/pruning, archive-progress coordination, and crash-safe POSIX storage with **zero PostgreSQL header dependencies** and **zero POSIX shared-memory coupling**.

## Protocol

Compute engines (`forkpg` and CLI tools) communicate with `cpgd` over the **multiplexed UDS/TCP framed wire protocol** specified in:
- [`proto/cpgd.proto`](proto/cpgd.proto) — public Protobuf v3 message contract
- [`proto/WIRE_PROTOCOL.md`](proto/WIRE_PROTOCOL.md) — 32-byte little-endian frame header with CRC32C integrity

Supported endpoint forms:
- Unix Domain Socket: `unix:///path/to/cpgd.sock` or `/path/to/cpgd.sock`
- TCP Socket: `tcp://127.0.0.1:15432`

## Build & Test

```bash
meson setup build
ninja -C build
meson test -C build --print-errorlogs
```

## Binaries

- `cpgd` — page-store daemon (`--endpoint ADDR --store DIR ...`)
- `cpgd_inspect` — read-only health/timeline/manifest/gc/owners/backpressure/pruning/compaction/relation inspector
- `cpgd_vacuum` — finite WAL vacuum trigger and status CLI
- `cpgd_import` — PostgreSQL `PGDATA` relation importer
- `cpgd_format_versions` — persisted on-disk format identity tool

See [`MAINTENANCE_POLICY.md`](MAINTENANCE_POLICY.md) for scope and maintenance policy.
