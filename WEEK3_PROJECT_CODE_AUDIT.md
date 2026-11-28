# MeshWeaver - Week 3 Technical Codebase Audit

**Document Details:**
- **Auditor**: Senior Distributed Systems Engineer
- **Project**: MeshWeaver – P2P Async Task Broker
- **Milestone Context**: Beginning of Week 3 Implementation Phase
- **Audit Date**: 28 November 2026
- **Status**: Complete & Verified (Read-Only Source & Test Inspection)

---

## A. Executive Summary

MeshWeaver is a lightweight peer-to-peer asynchronous task broker developed in Python 3.14. The system is designed with a standard-library-first philosophy, utilizing Python's built-in modules (`asyncio`, `socket`, `hashlib`, `hmac`, `ssl`, `json`, `ctypes`) for networking, telemetry, security, and scheduling. It relies on a single external dependency—`cloudpickle>=3.0.0`—which is necessary to serialize closures, lambdas, and dynamically defined functions that Python's standard `pickle` cannot handle. The project should therefore **not** be described as literally zero-dependency, but rather as standard-library-centric with a single, focused dependency.

MeshWeaver eliminates heavy centralized broker infrastructure (such as Celery, RabbitMQ, or Redis) by coordinating compute tasks across an autonomous mesh using UDP transport, Kademlia DHT overlay routing, Gossip resource telemetry, and client-side demultiplexing.

### Key Audit Findings
1. **Architectural Cohesion**: The codebase is cleanly decoupled across 10 core Python modules. Communication across subsystems relies on explicit wire framing prefixes (`MWDHT:`, `MWGOSSIP:`, `MWTK:`, `MWRS:`, `MWSTK`, `MWSRS`), enabling multiple distinct protocols to multiplex safely over a single asynchronous UDP socket.
2. **Current Verification Status**: The project has **154 automated unit and integration tests** passing with a 100% pass rate in ~8–10 seconds across 10 test modules. Live UDP loopback and TLS TCP stream operations are exercised without relying on external network dependencies.
3. **Core Engineering Strengths**:
   - Standard-library-centric architecture: Uses native standard-library modules for networking, event loops, cryptography, and OS telemetry, utilizing `cloudpickle` as its only external runtime dependency.
   - Native OS-level hardware profiling (Windows `ctypes` and Linux `/proc`) without requiring `psutil`.
   - Pre-execution cryptographic tamper detection (HMAC-SHA256) with constant-time verification (`hmac.compare_digest`).
   - Worker-side execution deduplication and in-flight request multiplexing via `TaskExecutionRegistry`.
   - Application-layer task reassignment and retry with strict `task_id` preservation across node failures.
4. **Primary Engineering Risks & Limitations**:
   - **Application Receive-Buffer Truncation vs. Network MTU Limits**:
     - *Application Receive-Buffer Truncation*: The socket receive buffer size is hardcoded (`BUFFER_SIZE = 4096` in `udp_client.py` and `8192` in `udp_server.py`). Any datagram exceeding the application buffer size passed to `sock.recvfrom()` is truncated by the operating system socket layer or raises an error.
     - *IP Fragmentation & Network MTU Limits*: Distinct from application receive-buffer limits, datagrams exceeding the network Path MTU undergo IP fragmentation across multiple packets at the network layer. As an illustrative example, a typical 1500-byte Ethernet MTU leaves a maximum unfragmented IPv4 UDP payload of 1472 bytes after deducting the standard 20-byte IPv4 header and 8-byte UDP header. This 1472-byte figure is an illustrative example rather than a universal Path MTU value, which varies across networks, tunnels, and VPNs. If any single IP fragment is dropped in transit, the entire UDP datagram is discarded, substantially increasing drop rates over physical networks.
   - **HMAC Scope & Pickle Deserialization Boundary**: HMAC-SHA256 verifies message integrity and confirms possession of the shared secret key, but it does not independently establish the identity of an individual peer when all cluster peers share the same key (it does not provide individual peer authentication). Furthermore, Python's `pickle`/`cloudpickle` engine is inherently unsafe for untrusted input: any peer possessing the shared secret key can craft arbitrary executable bytecode.
   - **Execution Semantics (At-Least-Once vs. Exactly-Once)**: Task ID preservation and worker-side registry deduplication do **not** guarantee distributed "exactly-once" execution. Worker crashes mid-execution, loss of in-memory registry state upon node reboot, or duplicate arrivals after the 300-second TTL will cause the task to be executed again.
   - **Static DHT Buckets & Sequential Lookups**: K-Buckets are pre-allocated across 160 fixed lists rather than a dynamic binary tree, and bootstrap lookups execute sequentially rather than with $\alpha = 3$ concurrent asynchronous queries.

---

## B. Existing Project Architecture

### High-Level Topology & Data Flow

```
┌────────────────────────────────────────────────────────────────────────────────────────┐
│                                 MESHWEAVER P2P NODE                                    │
│                                                                                        │
│   ┌────────────────────────┐  Discovers Peers   ┌──────────────────────────────────┐   │
│   │   Kademlia DHT Node    │ ─────────────────▶ │          RoutingTable            │   │
│   │       (dht.py)         │                    │   (160 K-Buckets, k=8, XOR)      │   │
│   └────────────────────────┘                    └──────────────────────────────────┘   │
│               │                                                  ▲                     │
│               │ Ingests Neighbors                                │ Discovered Peers    │
│               ▼                                                  │                     │
│   ┌────────────────────────┐  Samples Random Peers  ┌──────────────────────────────┐   │
│   │     Gossip Engine      │ ─────────────────────▶ │       Resource Monitor       │   │
│   │      (gossip.py)       │                        │   (Native CPU % & Free RAM)  │   │
│   └────────────────────────┘                        └──────────────────────────────┘   │
│               │                                                  │                     │
│               │ Caches Telemetry (30s TTL)                       │ Local Metrics       │
│               ▼                                                  ▼                     │
│   ┌────────────────────────┐  Evaluates Metrics ┌──────────────────────────────────┐   │
│   │       Task Router      │ ─────────────────▶ │     Target Peer Selection        │   │
│   │       (router.py)      │                    │ (Lowest CPU -> RAM -> Determin.) │   │
│   └────────────────────────┘                    └──────────────────────────────────┘   │
│               │                                                  │                     │
│               │ Dispatches over UDP                              │ Remote Endpoint     │
│               ▼                                                  ▼                     │
│   ┌────────────────────────┐  Signs Payload     ┌──────────────────────────────────┐   │
│   │     AsyncUDPClient     │ ─────────────────▶ │         Security Layer           │   │
│   │     (udp_client.py)    │                    │ (HMAC-SHA256 & TLS TCP Stream)   │   │
│   └────────────────────────┘                    └──────────────────────────────────┘   │
│               │                                                  ▲                     │
│               │ Single UDP Socket / Background Demux             │ Pre-Execution Check │
│               ▼                                                  │                     │
│   ┌────────────────────────┐  Worker Deduplication ┌─────────────────────────────────┐   │
│   │     AsyncUDPServer     │ ─────────────────▶ │       TaskExecutionRegistry      │   │
│   │     (udp_server.py)    │                    │ (PENDING/RUNNING/COMPLETED/FAIL) │   │
│   └────────────────────────┘                    └──────────────────────────────────┘   │
│               │                                                  │                     │
│               │ Offloads to Thread                               │ Cached Result       │
│               ▼                                                  ▼                     │
│   ┌────────────────────────┐  Executes Function ┌──────────────────────────────────┐   │
│   │    Executor Engine     │ ─────────────────▶ │       Function Result / Err      │   │
│   │      (executor.py)     │                    │      (serialize_result/MWRS:)    │   │
│   └────────────────────────┘                    └──────────────────────────────────┘   │
└────────────────────────────────────────────────────────────────────────────────────────┘
```

---

## C. Module-by-Module Technical Analysis

### 1. `node.py` (Node Lifecycle & Orchestration Entrypoint)
- **Role**: CLI entrypoint (`python node.py --host ... --port ... --bootstrap ...`).
- **Implementation**:
  - Initializes `DHTNode`, `GossipEngine` (5.0s interval), and `TaskExecutionRegistry`.
  - Spawns `run_server()` background coroutine on the specified host and port.
  - Handles initial `--bootstrap <ip>:<port>` joining.
  - Runs a live status loop printing active peer counts, telemetry snapshots, and triggering task TTL pruning (`task_registry.cleanup_expired()`).
- **Audit Findings**:
  - *Verified from source code*: Gracefully handles POSIX and Windows exit signals (`SIGINT`, `SIGBREAK`). Cleanly cancels server task and awaits teardown.
  - *Verified through tests*: Verified in multi-node integration suites (`test_dht.py`, `test_gossip.py`).
  - *Potential issue*: The status loop in `node.py` runs a hardcoded `while True: await asyncio.sleep(5.0)`. If launched programmatically in unit tests without CLI arguments, shutting down requires external task cancellation.

### 2. `udp_server.py` & `udp_client.py` (Core Networking Layer)
- **Role**: Non-blocking UDP transport, datagram demultiplexing, and response correlation.
- **Implementation**:
  - `udp_server.py`: Single event-loop socket listener `run_server()`. Routes incoming packets through `handle_message()`:
    - Route 0: `is_signed_payload(data)` $\rightarrow$ Validates HMAC-SHA256 signature before touching the body.
    - Route 1: `is_dht_payload(data)` (`MWDHT:`) $\rightarrow$ Routes to `dht_node.handle_dht_message()`.
    - Route 2: `is_gossip_payload(data)` (`MWGOSSIP:`) $\rightarrow$ Routes to `gossip_engine.handle_gossip_message()`.
    - Route 3: `is_task_payload(data)` (`MWTK:` / `MWSTK`) $\rightarrow$ Inspects task via `peek_task_id()`, checks `task_registry` for duplicates, executes via `asyncio.to_thread(execute_task)`, and caches/replies with `MWRES:`.
    - Route 4: Text `PING` $\rightarrow$ Responds with `PONG`.
  - `udp_client.py`: `AsyncUDPClient` maintains a correlation map `_pending_tasks: Dict[str, asyncio.Future]` and a single background demultiplexing task `_listen_loop()`. Fast tasks completing out-of-order match their registered future by `task_id`.
- **Audit Findings**:
  - *Verified from source code*: `AsyncUDPClient` prevents race conditions by registering the `asyncio.Future` in `_pending_tasks` **before** transmitting the UDP packet.
  - *Verified through tests*: 5+ concurrent tasks on a single client socket run without cross-talk (`test_task_id_matching.py`).
  - *Identified Networking Weaknesses (Distinct Issues)*:
    1. *Application Receive-Buffer Truncation*: `BUFFER_SIZE` is fixed at `4096` bytes in `udp_client.py` and `8192` in `udp_server.py`. Datagrams larger than this buffer will be truncated by `sock_recvfrom()` at the application level.
    2. *IP Fragmentation & Network MTU Limits*: Kept entirely separate from application-level receive-buffer truncation, datagrams that exceed the Path MTU must be fragmented into multiple IP packets at the network layer. For instance, on a typical 1500-byte Ethernet link, deducting a standard 20-byte IPv4 header and 8-byte UDP header yields a maximum unfragmented UDP payload of 1472 bytes. This 1472-byte figure is an illustrative baseline rather than a universal Path MTU constant (which may be further constrained by VPNs, PPPoE, or IPv6). When fragmentation occurs, the loss of any single fragment forces the receiving operating system to drop the entire datagram, causing elevated failure rates over lossy or congested physical networks.

### 3. `serializer.py` & `executor.py` (Task Framing & Execution Engine)
- **Role**: Serialization of arbitrary callables, lambdas, closures, arguments, and execution result envelopes.
- **Implementation**:
  - `serializer.py`: Uses `cloudpickle` to serialize functions into binary wire envelopes:
    - Task Request: `b"MWTK:v1:" + cloudpickle.dumps({"func": ..., "args": ..., "kwargs": ..., "task_id": ...})`
    - Task Result: `b"MWRES:" + cloudpickle.dumps({"status": "ok"|"error", "value": ..., "task_id": ...})`
    - `peek_task_id(payload)`: Unpacks only the outer dictionary to inspect `task_id` without unpickling heavy function code.
  - `executor.py`: `execute_task(payload)` unpacks the payload, executes `func(*args, **kwargs)`, catches exceptions, formats tracebacks, and returns binary result envelopes.
- **Audit Findings**:
  - *Verified from source code*: Execution is offloaded to a worker thread via `asyncio.to_thread(execute_task)` in `udp_server.py`, ensuring CPU-bound tasks do not block the asyncio event loop.
  - *Verified through tests*: Lambdas, nested functions, closures, exceptions, and standard functions verified in `test_serializer.py` (33 tests).
  - *Security Boundary*: Deserialization vulnerability: `cloudpickle.loads()` executes arbitrary code during unpickling. An untrusted party with the HMAC secret key can achieve remote code execution.

### 4. `dht.py` (Kademlia Overlay & Peer Discovery)
- **Role**: Decentralized overlay routing table and bootstrap discovery.
- **Implementation**:
  - `NodeID`: 160-bit integer (`os.urandom(20)` or `hashlib.sha1`). XOR distance metric $\Delta(x, y) = x \oplus y$.
  - `Peer`: Dataclass storing `node_id`, `ip`, `port`, `last_seen`, `resources`.
  - `KBucket`: Capacity $k=8$. Least-recently-seen replacement (MRU moved to tail).
  - `RoutingTable`: 160 buckets partitioned by distance bit length. Explicit self-exclusion.
  - `DHTNode`: Manages local routing table and handles `DHT_PING` $\rightarrow$ `DHT_PONG` and `FIND_NODE` $\rightarrow$ `NODES_FOUND` RPCs.
- **Audit Findings**:
  - *Verified from source code*: Passive discovery is implemented: every incoming valid DHT datagram automatically updates the sender's contact in the local routing table (`handle_dht_message()`).
  - *Verified through tests*: Multi-node dynamic bootstrap ($A \leftarrow B \leftarrow C \leftarrow D$) verified in `test_dht.py` (20 tests).
  - *Potential issue*: When a $k$-bucket is full (`len == 8`), `KBucket.add_or_update()` drops the candidate peer immediately instead of pinging the oldest peer to verify whether it is alive.

### 5. `gossip.py` (Resource Telemetry & Epidemic Dissemination)
- **Role**: Distributed hardware load monitoring and telemetry dissemination.
- **Implementation**:
  - `ResourceMonitor`: Native hardware monitoring without external wheels. Windows uses `ctypes` (`GetSystemTimes` for CPU %, `GlobalMemoryStatusEx` for RAM); Linux parses `/proc/stat` and `/proc/meminfo`.
  - `GossipEngine`: Runs an asynchronous background loop every 5.0 seconds. Picks $F=3$ random peers from the DHT routing table and transmits a `MWGOSSIP:` datagram containing CPU %, free RAM MB, and a sample of known neighbor addresses (epidemic propagation).
  - Telemetry cache prunes entries older than `stale_threshold = 30.0` seconds.
- **Audit Findings**:
  - *Verified from source code*: `GossipEngine` piggybacks known neighbors, allowing network partitions to heal and cross-cluster peers to be discovered even without direct bootstrap.
  - *Verified through tests*: Verified in `test_gossip.py` (13 tests passed in 1.604s).
  - *Potential issue*: Telemetry timestamps rely on local system time (`time.time()`). Severe clock skew between nodes could cause valid telemetry to be prematurely marked stale.

### 6. `router.py` (Decentralized Scheduling & Fault-Tolerant Reassignment)
- **Role**: Multi-metric worker selection, remote task dispatch, and self-healing task retry.
- **Implementation**:
  - `TaskRouter.select_target_peer()`: Evaluates active peer telemetry cached by `GossipEngine`.
    - Ranking hierarchy: Lowest CPU % $\rightarrow$ Highest Free RAM MB $\rightarrow$ Deterministic `node_id` tie-break.
    - Excludes nodes in `exclude_nodes` set and records older than `stale_threshold`.
  - `TaskRouter.dispatch_task()`:
    - Generates and preserves `task_id` across retries.
    - Transmits task payload to chosen worker over UDP.
    - On worker timeout (`TimeoutError`) or connection reset (`ConnectionResetError`): excludes failed worker, increments `attempts`, and reassigns task to the next best healthy peer up to `max_retries`.
    - Fallback: Falls back to local execution via `run_task_locally()` if configured (`fallback_to_local=True`).
- **Audit Findings**:
  - *Verified from source code*: Task IDs remain 100% invariant across retries, ensuring worker deduplication registries do not re-execute tasks.
  - *Verified through tests*: Verified across 33 tests in `test_router.py`, `test_router_dispatch.py`, and `test_router_retry.py`.
  - *Execution Semantics Boundary*: Reassignment provides **at-least-once** execution semantics, not distributed exactly-once. If a worker crashes mid-task, the router reassigns the work to another node, executing the task callable again.

### 7. `task_registry.py` (Worker-Side Duplicate Protection & Execution State Machine)
- **Role**: Tracks task lifecycle on worker nodes to prevent duplicate compute runs.
- **Implementation**:
  - State Machine: `PENDING` $\rightarrow$ `RUNNING` $\rightarrow$ `COMPLETED` / `FAILED`.
  - Concurrent Duplicate Handling: If a duplicate `task_id` arrives while original execution is `RUNNING`, the worker creates an `asyncio.Future` waiter. When the active worker thread completes, all waiting requests receive the result simultaneously without duplicate function execution.
  - Cached Replay: Duplicate requests arriving after completion receive the cached serialized result envelope directly.
  - TTL Expiration: Completed/failed records are safely pruned after `ttl_seconds = 300.0`.
- **Audit Findings**:
  - *Verified from source code*: Thread-safe state transitions protected by `asyncio.Lock()`.
  - *Verified through tests*: 14 dedicated tests in `test_task_registry.py`.
  - *Limitations on Duplicate Protection*:
    - **Worker Crashes**: If a worker process terminates mid-execution, its in-memory registry is lost.
    - **TTL Expiry**: If a duplicate request arrives after the 300-second record TTL has elapsed, the registry will treat it as a new task and execute it again.
    - **Distributed Exactly-Once Non-Guarantee**: Duplicate protection is local and in-memory. It does not provide global, distributed exactly-once execution across node crashes.

### 8. `security.py` (HMAC-SHA256 Signatures & TLS Stream Transport)
- **Role**: Cryptographic datagram integrity verification and secure TCP stream communication.
- **Implementation**:
  - Cryptographic Signatures (UDP):
    - Wire layout: `[Magic: 5B ("MWSTK"/"MWSRS")][HMAC-SHA256: 32B][Raw Payload: NB]`.
    - Verification: `verify_and_unpack_payload()` computes expected digest and validates via `hmac.compare_digest` (constant-time, immune to timing attacks).
    - Pre-execution check: Rejects tampered payloads before deserialization.
  - Stream Security (TCP):
    - `create_ssl_context()`: Configures TLS 1.2+ server/client contexts with certificate chain and CA bundle validation.
    - `SecureTCPServer` / `SecureTCPClient`: Asynchronous TCP streams over TLS with mutual peer verification.
- **Audit Findings**:
  - *Verified from source code*: Correctly enforces protocol boundaries: standard `ssl` is stream-only (TCP); UDP datagrams are authenticated via HMAC-SHA256 signatures.
  - *Verified through tests*: 20 dedicated security tests in `test_security.py`.
  - *Cryptographic Scope & Identity Limitation*: HMAC-SHA256 verifies message integrity and validates possession of the shared secret key. However, because all nodes in the cluster share the same symmetric key, HMAC does not independently establish the identity of an individual peer (it does not provide individual peer authentication). Additionally, UDP payloads are signed rather than encrypted, leaving payload bytes readable in plaintext on the wire.

---

## D. Completed Functionality Status

| Subsystem | Feature / Requirement | Implementation File | Test Verification |
| :--- | :--- | :--- | :--- |
| **Transport** | Non-blocking Async UDP Client & Server | `udp_server.py`, `udp_client.py` | `test_udp.py` (8 tests) |
| **Transport** | PING-PONG Liveness Healthcheck | `udp_server.py`, `udp_client.py` | `test_udp.py` |
| **Serialization** | Binary Task & Result Envelopes (`MWTK:`, `MWRS:`) | `serializer.py`, `executor.py` | `test_serializer.py` (33 tests) |
| **Serialization** | Function, Lambda, Closure Serialization | `serializer.py` (`cloudpickle`) | `test_serializer.py` |
| **Execution** | Threaded Non-blocking Task Execution | `udp_server.py` (`to_thread`) | `test_serializer.py` |
| **Execution** | Remote Exception Capture & Traceback Serialization | `executor.py` | `test_serializer.py` |
| **DHT Overlay** | 160-Bit NodeID & XOR Distance Metric | `dht.py` (`NodeID`) | `test_dht.py` (20 tests) |
| **DHT Overlay** | Bounded K-Buckets ($k=8$) & Least-Recently-Seen | `dht.py` (`KBucket`) | `test_dht.py` |
| **DHT Overlay** | 160-Bucket Distance Table & Self-Exclusion | `dht.py` (`RoutingTable`) | `test_dht.py` |
| **DHT Overlay** | Decentralized Multi-Node Bootstrap Discovery | `dht.py` (`DHTNode.bootstrap`) | `test_dht.py` |
| **Gossip** | Zero-Dependency Native CPU & RAM Telemetry | `gossip.py` (`ResourceMonitor`) | `test_gossip.py` (13 tests) |
| **Gossip** | Periodic Dissemination & Epidemic Neighbor Discovery | `gossip.py` (`GossipEngine`) | `test_gossip.py` |
| **Scheduling** | Multi-Metric Peer Selection (Lowest CPU $\rightarrow$ RAM) | `router.py` (`TaskRouter`) | `test_router.py` (14 tests) |
| **Scheduling** | Stale Telemetry Pruning & Candidate Node Exclusion | `router.py` | `test_router.py` |
| **Scheduling** | Configurable Local Fallback Execution | `router.py` (`run_task_locally`) | `test_router.py` |
| **Scheduling** | Structured `TaskExecutionResponse` & Monotonic Timings | `router.py` | `test_router_dispatch.py` (9 tests) |
| **Correlation** | Unique Task ID Generation (`task_<uuid>`) | `udp_client.py`, `router.py` | `test_task_id_matching.py` (13 tests) |
| **Correlation** | Single Background Demux Listener Loop per Client | `udp_client.py` (`_listen_loop`) | `test_task_id_matching.py` |
| **Correlation** | Out-of-Order Result Delivery & Pipelining | `udp_client.py` | `test_task_id_matching.py` |
| **Deduplication**| Worker Execution Registry & State Machine | `task_registry.py` | `test_task_registry.py` (14 tests) |
| **Deduplication**| In-Flight Duplicate Waiter Multiplexing | `task_registry.py`, `udp_server.py`| `test_task_registry.py` |
| **Deduplication**| Completed Task Result Caching & Replay | `task_registry.py`, `udp_server.py`| `test_task_registry.py` |
| **Deduplication**| Configurable TTL Record Pruning (300s) | `task_registry.py` | `test_task_registry.py` |
| **Fault Tolerance**| Automatic Worker Timeout Detection & Failover | `router.py` (`dispatch_task`) | `test_router_retry.py` (10 tests) |
| **Fault Tolerance**| Task ID Preservation Across Reassignment Attempts | `router.py` | `test_router_retry.py` |
| **Fault Tolerance**| Configurable Retry Limits (`max_retries`) & Delays | `router.py` | `test_router_retry.py` |
| **Security** | Cryptographic HMAC-SHA256 Signing (`MWSTK`/`MWSRS`) | `security.py` | `test_security.py` (20 tests) |
| **Security** | Constant-Time Signature Verification (`compare_digest`)| `security.py` | `test_security.py` |
| **Security** | Pre-Execution Tamper Rejection | `udp_server.py`, `security.py` | `test_security.py` |
| **Security** | TLS 1.2+ Secure TCP Stream Server & Client | `security.py` | `test_security.py` |

---

## E. Incomplete Functionality & Missing Capabilities

1. **Active K-Bucket Liveness Probing**:
   - *Current implementation*: When `len(bucket.peers) == k`, `KBucket.add_or_update()` immediately returns `False`.
   - *Kademlia standard*: When saturated, the node should ping the head peer (`peers[0]`) to check if it is still responsive before dropping the new candidate.
2. **Asynchronous $\alpha$-Concurrent Iterative DHT Lookups**:
   - *Current implementation*: `ALPHA: int = 3` is declared in `dht.py`, but `DHTNode.bootstrap()` queries discovered neighbors sequentially in a single `for` loop.
   - *Kademlia standard*: Nodes should maintain a shortlist of $k$ closest peers, continuously querying $\alpha = 3$ peers concurrently using `asyncio.gather` until the shortlist converges.
3. **Large Payload Chunking & UDP Fragmentation Handover**:
   - *Current implementation*: Datagrams exceeding `BUFFER_SIZE` (4096 bytes) fail or truncate at the application socket layer.
   - *Missing capability*: No automatic splitting of large payloads across multiple datagrams, and no dynamic transport handover to the `SecureTCPServer` TLS stream socket for payloads larger than 4KB.
4. **Intermediate Task Heartbeats**:
   - *Current implementation*: The client awaits task execution for up to `timeout` seconds (e.g. 10s). If the worker crashes at second 1, the client waits the full 10s before timing out and triggering reassignment.
   - *Missing capability*: Worker does not send periodic "in-progress" heartbeats for long-running compute jobs.
5. **Dynamic Key Exchange & Zero-Trust Session Management**:
   - *Current implementation*: Uses a single shared symmetric key (`secret_key`) across all nodes.
   - *Missing capability*: No public-key cryptography or Diffie-Hellman session key derivation across uncoordinated nodes.

---

## F. Identified Bugs, Fragilities and Architectural Risks

| # | Severity | Subsystem | Description & Root Cause | Impact |
| :---: | :---: | :--- | :--- | :--- |
| **R1** | **HIGH** | `serializer.py` | **Pickle Remote Code Execution Vulnerability**: Python `pickle`/`cloudpickle` unpickling can execute arbitrary system calls via `__reduce__`. While HMAC-SHA256 verifies message integrity and validates possession of the shared secret key, it does not provide individual peer authentication in a shared-key cluster, nor does it sandbox execution. | Any compromised node holding the shared secret key can execute arbitrary commands on all worker nodes. |
| **R2** | **MEDIUM** | `udp_client.py` | **Application Receive-Buffer Truncation**: `BUFFER_SIZE = 4096` in `udp_client.py` and `8192` in `udp_server.py`. Functions returning large datasets or numpy arrays exceeding this application buffer will fail with `OSError` or silent truncation. | Complex compute tasks returning large payloads fail at the application socket layer. |
| **R3** | **MEDIUM** | Network Layer | **IP Fragmentation & Path MTU Packet Loss**: Distinct from application receive-buffer limits, UDP datagrams exceeding the Path MTU undergo IP fragmentation. For example, a typical 1500-byte Ethernet MTU allows an illustrative maximum unfragmented IPv4 UDP payload of 1472 bytes (1500 - 20-byte IP header - 8-byte UDP header; actual Path MTU varies). If any single fragment is dropped, the entire datagram is discarded. | High failure and retransmission rates when sending tasks across physical routers and the public Internet. |
| **R4** | **MEDIUM** | `router.py` | **At-Least-Once Execution Semantics**: Task ID preservation and worker deduplication prevent repeat executions under normal retries, but do not guarantee exactly-once execution across worker crashes, node restarts, or after the 300s registry TTL expires. | Non-idempotent compute tasks may be re-executed upon node failure. |
| **R5** | **MEDIUM** | `router.py` | **Deterministic Error Reassignment Loop**: When `retry_on_remote_error=True`, if a task raises an inherent runtime error (e.g., `TypeError` due to invalid arguments), `TaskRouter` reassigns the task to another worker up to `max_retries`. | Wastes compute cycles re-executing unfixable application bugs across multiple nodes. |
| **R6** | **LOW** | `gossip.py` | **Clock Skew Sensitivity**: Stale telemetry pruning checks `time.time() - rec.timestamp > stale_threshold`. Local system time differences across nodes can cause premature telemetry eviction. | Nodes with unsynchronized system clocks may fail to schedule tasks to valid peers. |
| **R7** | **LOW** | `task_registry.py`| **Memory Growth Under High Throughput**: Completed tasks remain cached in memory for 300 seconds. While pruned by `cleanup_expired()`, high-frequency short tasks will increase RAM usage. | Potential memory bloat in sustained high-throughput workloads. |

---

## G. Missing Test Scenarios

While all 154 existing tests pass, the following critical distributed systems scenarios are currently unexercised in the test suite:

1. **Network Packet Loss & Dropped Datagram Simulation**:
   - *Scenario*: Simulating a 15–25% lossy UDP network layer where task request packets or result response packets are dropped in transit.
   - *Objective*: Verify whether client timeout and `TaskRouter` reassignment safely recover without hanging or corrupting the demux future table.
2. **Worker Mid-Execution Crash**:
   - *Scenario*: Terminating or cancelling the worker process while a task is in `RUNNING` state inside `asyncio.to_thread`.
   - *Objective*: Verify that the client detects the dead connection, cleans up `_pending_tasks`, and reassigns the task to another peer (confirming at-least-once behavior).
3. **Payload Exceeding MTU and Application Buffer Limits**:
   - *Scenario*: Submitting a task callable with a 100KB payload or returning a 1MB data structure.
   - *Objective*: Verify graceful error reporting rather than silent socket truncation or unhandled `OSError`.
4. **Network Partition & Healing (Split-Brain Mesh)**:
   - *Scenario*: Partitioning a 6-node cluster into two isolated 3-node subnets, then restoring connectivity.
   - *Objective*: Verify that Gossip epidemic propagation and Kademlia routing tables re-converge autonomously.
5. **Worker Task Queue Saturation (Concurrency Pressure)**:
   - *Scenario*: Flooding a single worker node with 50 simultaneous compute requests.
   - *Objective*: Verify thread pool behavior in `asyncio.to_thread` and ensure the event loop remains responsive to DHT and Gossip packets.

---

## H. Recommended Architectural Improvements

1. **Hybrid Transport Architecture (UDP Signaling + TLS TCP Data Plane)**:
   - Use UDP for low-latency, lightweight signaling: Kademlia peer discovery, Gossip telemetry, and small task RPCs (<1400 bytes to stay below MTU limits).
   - Automatically transition large tasks, closures, or return values exceeding MTU / application buffer thresholds to the already-verified `SecureTCPServer` / `SecureTCPClient` TLS stream transport.
2. **Intermediate Progress Heartbeating**:
   - For compute tasks with `timeout > 3.0s`, have worker nodes emit lightweight UDP progress heartbeats (`b"MWPROGRESS:<task_id>"`) every 1.0s.
   - The client resets its inactivity timer upon receiving a heartbeat, enabling long-running tasks without requiring long dead-worker detection timeouts.
3. **Sandboxed Worker Execution Isolation**:
   - Isolate `execute_task` inside a separate sandboxed subprocess (`multiprocessing.Process`) with restricted permissions and resource limits rather than running unpickled code in the server's main process thread.
4. **Adaptive K-Bucket Saturation Probing**:
   - In `KBucket.add_or_update()`, if the bucket is full, asynchronously ping `self.peers[0]` with a 500ms timeout before rejecting a newly discovered candidate peer.

---

## I. Prioritised Week 3 and Week 4 Roadmap

```
Week 3: Task Scheduling, Load Balancing, Fault Tolerance & Hybrid Transport
Week 4: Performance Benchmarking, Concurrency Hardening & Final Documentation
```

### Milestone Breakdown

| Phase | Priority | Component | Objective | Deliverables |
| :---: | :---: | :--- | :--- | :--- |
| **Week 3.1** | **P0** | **Hybrid Payload Transport** | Integrate `SecureTCPServer` / `SecureTCPClient` as a data plane for payloads exceeding MTU limits. | Automatic handover in `router.py` when payload length > 1400 bytes. |
| **Week 3.2** | **P0** | **Long-Running Task Heartbeats** | Implement worker-to-client progress heartbeats (`MWPROGRESS:`) to distinguish between slow computations and dead nodes. | Heartbeat loop in `udp_server.py`; timeout extension in `udp_client.py`. |
| **Week 3.3** | **P1** | **Failure Recovery Demo Script** | Create an end-to-end interactive demo proving seamless worker failover. | `demos/demo_worker_failover.py`: kills a worker node mid-task and proves seamless reassignment. |
| **Week 3.4** | **P1** | **Fault Simulation Test Suite** | Add tests simulating dropped UDP packets, mid-task crashes, and buffer boundary overflows. | `tests/test_fault_injection.py`. |
| **Week 4.1** | **P0** | **Benchmark & Metrics Suite** | Measure throughput (tasks/sec), dispatch latency, and gossip overhead across 10+ node clusters. | `benchmarks/run_benchmarks.py` with tabular latency percentiles (p50, p95, p99). |
| **Week 4.2** | **P1** | **Worker Concurrency Throttling** | Add configurable max-concurrency limits to `udp_server.py` to prevent thread pool starvation under heavy load. | Dynamic concurrency semaphore in `udp_server.py`. |
| **Week 4.3** | **P0** | **Final Technical Documentation** | Consolidate architecture reviews, API references, deployment guides, and viva prep into final deliverables. | `FINAL_PROJECT_REPORT.md` and updated `README.md`. |
