# Maintenance Policy

`cpgd` (`forks-world/cpgd`) is the **open-source freestanding C reference page-store daemon** extracted from `forks-world/forkpg` (`contrib/pagestore`).

## Role in the Architecture

1. **Open-source standalone daemon**: Provides a zero-dependency C11/POSIX reference implementation of the page-store server, CLI tools (`cpgd_inspect`, `cpgd_vacuum`, `cpgd_import`, `cpgd_format_versions`), persisted-format fixtures, and crash/soak/fuzz verification suites.
2. **Protocol boundary**: Communicates with compute engines (`forkpg` and future engines) exclusively over the public framed UDS/TCP protocol defined in [`proto/cpgd.proto`](proto/cpgd.proto) and [`proto/WIRE_PROTOCOL.md`](proto/WIRE_PROTOCOL.md), with no shared-memory coupling and no PostgreSQL header dependencies.
3. **Differential testing oracle**: Serves as the baseline reference oracle for correctness, snapshot/COW invariants, retention/pruning semantics, and H1 crash recovery.

## Scope

- Bug fixes, protocol compatibility fixes, security fixes, and regression tests are welcome.
- New cloud-scale storage features (object-storage durability, multi-engine MySQL/InnoDB support, serverless compute orchestration, horizontal sharding) are developed in separate implementations speaking the same public protocol boundary.
