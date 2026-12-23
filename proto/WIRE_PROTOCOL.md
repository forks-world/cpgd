# `cpgd` Framed Wire Protocol Specification (v1)

## Overview

`cpgd` communicates with clients over stream sockets:
- **Unix Domain Sockets (default for single-host)**: `unix:///abs/path.sock` or `/abs/path.sock`
- **TCP Sockets (remote / cross-container)**: `tcp://host:port`

Every message in both directions is wrapped in a fixed **32-byte little-endian frame header** followed by `body_len` bytes of payload.

## Frame Header Layout (32 bytes, little-endian)

| Offset | Size | Field | Description |
|---:|---:|---|---|
| 0 | 4 | `magic` | `0x44475043` (`"CPGD"`) |
| 4 | 2 | `version` | Wire protocol version (`1`) |
| 6 | 2 | `flags` | Bit 0: `RESPONSE`, Bit 1: `CRC32C` (payload checksum enabled) |
| 8 | 4 | `msg_type` | `FrameMessageType` (`1..9`) |
| 12 | 4 | `body_len` | Payload length in bytes (`<= 4 MiB`) |
| 16 | 8 | `req_id` | Client-assigned correlation ID echoed in response |
| 24 | 4 | `header_crc` | Castagnoli CRC32C over bytes `[0..23]` |
| 28 | 4 | `body_crc` | Castagnoli CRC32C over payload (`0` if `CRC32C` flag unset) |

## Handshake

Immediately after connecting, a client sends `CPGD_MSG_HELLO` with its `expected_page_size` (`0` to accept any) and `required_caps` bitmask. The server validates compatibility and replies `CPGD_MSG_HELLO_ACK` containing `daemon_instance`, `protocol_version`, `page_size`, `io_unit`, `nshards`, and `frontend_capabilities`.

## Connection-Scoped Admission Fencing

Checkpoint admission fences (`CPGD_MSG_FENCE_BEGIN/ACTIVE/END`) are owned by the open connection rather than a host-local PID in shared memory. If the owning compute process crashes or closes its socket, `cpgd` releases the fence immediately on EOF.

## Concurrency Model

There is no fixed channel ceiling (`PS_MAX_CHANNELS = 128` is removed). Each client connection is served independently so backpressured or admission-deferred writes on one connection never stall reads or inspection requests on any other connection.
