# Design Document: Job Worker Service (Level 4)

## 1. Overview

A service that runs arbitrary processes on a remote host on behalf of authenticated, authorized clients. The system has three pieces: a Go **worker library** that owns the lifecycle of jobs and their output, a **gRPC server** that exposes the library over mTLS, and a **CLI** that drives the server. This document covers Level 4 scope only; Level 5 (cgroup-based isolation) is intentionally not designed here, though the boundaries are chosen so it can be slotted in later without API churn.

## 2. Goals and Scope

**In scope (Level 4):**
- Worker library that starts arbitrary OS processes, tracks status, and captures output.
- gRPC API (mTLS-only) for Start / Stop / Status / StreamOutput.
- Output streaming from the start of execution, supporting multiple concurrent subscribers, with no busy-waiting and no assumptions about output being text.
- CLI client for the same four operations.
- mTLS authentication with a strong, fixed TLS configuration; owner-based authorization.

**Explicitly out of scope:**
- Resource isolation (cgroups, namespaces) — Level 5.
- Persistence of jobs or output across server restarts; everything lives in memory.
- Multi-host clustering, scheduling, queuing.
- File transfer or interactive stdin to jobs.
- Cert rotation/reload at runtime; certs are loaded at startup.
- Rate limiting and quotas.

## 3. Architecture

```
┌────────────────┐    mTLS / gRPC      ┌──────────────────────┐
│   CLI client   │ ──────────────────► │   gRPC server        │
└────────────────┘                     │ ┌──────────────────┐ │
                                       │ │  Worker library  │ │
                                       │ │  - Manager       │ │
                                       │ │  - Job           │ │
                                       │ │  - OutputBuffer  │ │
                                       │ └──────────────────┘ │
                                       └──────────────────────┘
                                                  │
                                                  ▼
                                          os/exec processes
```

Packages:
- `pkg/worker` — pure library, no networking. Unit-testable in isolation.
- `pkg/server` — gRPC server, auth, authz, glue.
- `cmd/worker` — server binary. `cmd/workerctl` — CLI binary.

**Language:** Go. Native cross-compilation, `os/exec` plus a clean path to cgroups via `syscall` for Level 5, mature gRPC and `crypto/tls` stacks.

## 4. Worker Library

### 4.1 Public API (sketch)

```go
type Manager struct { /* ... */ }

func NewManager() *Manager

// Start launches a new job. owner is opaque to the library; the server
// passes the mTLS identity here.
func (m *Manager) Start(owner string, cmd string, args []string) (jobID string, err error)

// Stop sends SIGKILL. Idempotent: nil if the job already exited.
func (m *Manager) Stop(jobID string) error

// Status returns a snapshot of the job's state.
func (m *Manager) Status(jobID string) (JobStatus, error)

// Output returns a Reader that yields the job's bytes from offset 0.
// Multiple concurrent calls return independent Readers. The Reader
// returns io.EOF once the job has exited and all bytes are delivered.
func (m *Manager) Output(ctx context.Context, jobID string) (io.ReadCloser, error)

// Owner is used by the server for authorization checks.
func (m *Manager) Owner(jobID string) (string, error)

type JobStatus struct {
    ID        string
    State     State // Running, Exited, Killed
    PID       int
    Owner     string
    StartedAt time.Time
    ExitedAt  time.Time // zero if running
    ExitCode  int       // -1 if killed by signal
    Signal    string    // signal name, empty if exited normally
}
```

### 4.2 Job Lifecycle

1. **Start.** Validate non-empty command. Generate a UUIDv4 job ID. Build an `OutputBuffer` (§4.3) and wire both stdout and stderr of `exec.Cmd` to it. Call `cmd.Start()` to fork+exec. Record PID and start time under the manager's mutex. Spawn a reaper goroutine that runs `cmd.Wait()`, records exit info, transitions state to `Exited` or `Killed`, and closes the `OutputBuffer` (which wakes every blocked subscriber for EOF).
2. **Stop.** `cmd.Process.Kill()` (SIGKILL). Idempotent — if the reaper has already transitioned the job to a terminal state, return nil. SIGKILL is deterministic and requires no grace-period tuning; we explicitly do not assume the child handles signals. Level 5 will replace this with a cgroup-wide kill.
3. **Status.** Read-only snapshot under the manager's mutex.
4. **Output.** See §4.3.

### 4.3 Output Streaming

Requirements:
- Replay from start of execution.
- Multiple concurrent subscribers, independently paced.
- No busy-waiting / polling.
- Opaque bytes — works for text and binary.

**Approach:** one growing in-memory `[]byte` per job, plus broadcast-on-write notification using a slice of one-shot `chan struct{}`.

```go
type OutputBuffer struct {
    mu      sync.Mutex
    data    []byte
    closed  bool
    waiters []chan struct{}
}

func (b *OutputBuffer) Write(p []byte) (int, error) {
    b.mu.Lock()
    b.data = append(b.data, p...)
    w := b.waiters
    b.waiters = nil
    b.mu.Unlock()
    for _, c := range w { close(c) }
    return len(p), nil
}

// readAt returns any bytes past off. If none and not closed, returns a
// notify channel that the next Write (or Close) will close.
func (b *OutputBuffer) readAt(off int) (data []byte, notify <-chan struct{}) {
    b.mu.Lock()
    defer b.mu.Unlock()
    if off < len(b.data) {
        out := make([]byte, len(b.data)-off)
        copy(out, b.data[off:])
        return out, nil
    }
    if b.closed { return nil, nil }
    ch := make(chan struct{})
    b.waiters = append(b.waiters, ch)
    return nil, ch
}
```

Each subscriber holds its own `offset int` and loops: read what's available, ship it, then either block on the notify channel or return `io.EOF` if closed-and-drained. Replay falls out because every subscriber starts at offset 0. Concurrent subscribers are independent because state is per-subscriber. No polling because subscribers block on `chan struct{}` that the writer closes. Bytes are opaque because the buffer never inspects them.

**Cancellation.** The subscriber's wait is `select { case <-notify: case <-ctx.Done(): }`. When the gRPC stream's context is cancelled (client disconnect, server shutdown), the goroutine exits and is garbage-collected. No subscriber leak.

**stdout vs. stderr.** Both pipes write into the same buffer through a `multiOutput` wrapper that locks per `Write`, so byte boundaries are preserved. Combined output keeps the API small and matches `command 2>&1`. The tradeoff is that consumers can't tell stderr from stdout. A future protocol revision could tag chunks or add a second RPC without breaking existing clients.

**Unbounded growth.** The buffer grows for the life of the job; a process producing many GB of output will OOM the worker. A ring buffer would conflict with "output from start of execution," so the real fix is spilling to disk. We accept the limitation at Level 4 and call it out in the README.

## 5. gRPC API

```proto
syntax = "proto3";
package worker.v1;

service JobWorker {
  rpc Start  (StartRequest)  returns (StartResponse);
  rpc Stop   (StopRequest)   returns (StopResponse);
  rpc Status (StatusRequest) returns (StatusResponse);
  rpc StreamOutput (StreamOutputRequest) returns (stream OutputChunk);
}

message StartRequest  { string command = 1; repeated string args = 2; }
message StartResponse { string job_id = 1; }

message StopRequest   { string job_id = 1; }
message StopResponse  {}

message StatusRequest { string job_id = 1; }
message StatusResponse {
  string job_id     = 1;
  State  state      = 2;
  int32  pid        = 3;
  int64  started_at = 4;  // unix nanos
  int64  exited_at  = 5;  // unix nanos, 0 if running
  int32  exit_code  = 6;
  string signal     = 7;
  string owner      = 8;
}
enum State { STATE_UNSPECIFIED = 0; RUNNING = 1; EXITED = 2; KILLED = 3; }

message StreamOutputRequest { string job_id = 1; }
message OutputChunk         { bytes data = 1; }
```

**Error mapping:** `NOT_FOUND` for unknown or not-owned job IDs (see §6.4), `INVALID_ARGUMENT` for empty command or exec failure at start, `UNAUTHENTICATED` for missing/invalid client cert (handled at TLS layer — handshake fails before gRPC sees the call), `INTERNAL` otherwise.

**Job IDs:** UUIDv4. Not guessable, no enumeration, no leak of job count.

## 6. Security

### 6.1 TLS configuration

- **Protocol:** TLS 1.3 only. Server and client both set `MinVersion = MaxVersion = VersionTLS13`. Eliminates downgrade footguns and legacy cipher suites.
- **Cipher suites:** TLS 1.3 in Go is not configurable per-connection; the implementation negotiates from the three AEAD suites — `TLS_AES_128_GCM_SHA256`, `TLS_AES_256_GCM_SHA256`, `TLS_CHACHA20_POLY1305_SHA256`. All three provide forward secrecy.
- **Key exchange / curves:** `CurvePreferences = [X25519, P-256]`.
- **Client auth:** `tls.RequireAndVerifyClientCert` with a configured CA pool. Server presents a chain validated against the same CA pool by the client.
- **Server name verification:** clients validate the server SAN against the dial target. CLI accepts `--server-name` for cases where the dial host differs.

### 6.2 Certificate strategy

For the assignment, certs are pre-generated and checked in under `certs/`, produced by `scripts/gen-certs.sh`:
- Root CA: ECDSA P-256, SHA-256, 10-year validity.
- Server cert: signed by the CA; SANs include `127.0.0.1` and `localhost`.
- Client certs `alice` and `bob`: signed by the CA; each has a URI SAN like `spiffe://worker.local/alice` carrying its identity.

This makes smoke tests and reviewer setup reproducible without changing the trust model — in production these would come from an external PKI; nothing in the code paths assumes the local script.

### 6.3 Authentication

The mTLS handshake authenticates the peer. After the handshake, the server reads the verified peer chain off the gRPC context (`peer.FromContext` → `AuthInfo` → `*tls.ConnectionState`) and extracts the client identity from the leaf cert's first URI SAN. CN is intentionally not used (deprecated for identity per RFC 6125).

We deliberately do **not** layer any application-level auth (bearer tokens, API keys) on top of mTLS, per the requirements.

### 6.4 Authorization

Owner-based. When a job is started, the server records `owner = <client identity>`. Every subsequent RPC requires the caller's identity to match the job's owner. **Unknown job IDs and other-owner job IDs both return `NOT_FOUND`** — distinguishing them would let one user probe the existence of another's jobs.

Alternatives considered:
- Role-based with `admin` / `user`. More flexible, adds a roles file the assignment doesn't ask for.
- Per-job ACLs with grant/revoke. Adds API surface for sharing that nothing in the requirements asks for.

Owner-based gives a real authorization decision with the smallest moving parts.

**Note on "multiple concurrent clients" and identity.** The Level 4 requirement that multiple clients can stream the same job is satisfied here by allowing multiple connections *from the same identity* — e.g. one user with several open shells, or a user plus a long-lived tail process, all authenticating with the same client cert. They all pass the owner check and all get independent replay streams from the buffer (the fan-out is identity-agnostic at the buffer layer). Cross-identity streaming — Bob streaming a job Alice started — is currently blocked by the owner check and returns `NOT_FOUND`.

**Open question for reviewers:** is "multiple concurrent clients" intended to mean *multiple distinct users* viewing the same job, or *multiple clients of the same user*? The current design picks the latter as the simpler reading; if cross-user read access is in scope, options include (a) dropping the owner check on `StreamOutput` only — read-only access for anyone authenticated, control still owner-only, or (b) adding a `--public` flag at `Start` time. Both expand the spec; we'd want explicit guidance before adopting either.

## 7. CLI UX

Binary: `workerctl`. Connection flags are shared across subcommands and defaultable from env vars so examples stay short:

```
workerctl --addr HOST:PORT \
          --ca certs/ca.pem --cert certs/alice.pem --key certs/alice.key \
          <subcommand>
```

Defaults: `--addr=127.0.0.1:8443`, cert paths from `$WORKERCTL_CA` / `$WORKERCTL_CERT` / `$WORKERCTL_KEY` or files in the current directory.

### Examples

Start. Anything after `--` is the job's command line; `--` prevents the CLI from interpreting flags meant for the job.
```
$ workerctl start -- /bin/sh -c 'for i in 1 2 3; do echo $i; sleep 1; done'
job: 7b3f2c4e-8d09-4e2f-b1e3-1a5fa9d2c3a1
```

Status while running:
```
$ workerctl status 7b3f2c4e-8d09-4e2f-b1e3-1a5fa9d2c3a1
job:      7b3f2c4e-8d09-4e2f-b1e3-1a5fa9d2c3a1
state:    RUNNING
pid:      4711
started:  2026-06-18T19:42:01Z
owner:    alice
```

After exit:
```
state:     EXITED
exit_code: 0
exited:    2026-06-18T19:42:04Z
```

Stream output. Raw bytes go to stdout, suitable for piping into `less`, `hexdump`, `tee file`:
```
$ workerctl logs 7b3f2c4e-...
1
2
3
```

Stop:
```
$ workerctl stop 7b3f2c4e-...
stopped
```

A second `stop` succeeds with `already exited` for idempotency.

**Exit codes:** 0 success, 1 usage error, 2 RPC error, 3 authorization failure (`NOT_FOUND` from the server is reported as authz failure to the user, since to them it's indistinguishable). This lets shell scripts branch on outcome.

## 8. Edge cases

| Scenario | Behavior |
|---|---|
| Empty command | `INVALID_ARGUMENT`, no job created |
| Command does not exist | `cmd.Start` fails → `INVALID_ARGUMENT`, no job created |
| Stop a job that already exited | succeed (idempotent) |
| Stop a job owned by another user | `NOT_FOUND` (don't leak existence) |
| Status for unknown job | `NOT_FOUND` |
| StreamOutput attaches after exit | server replays the full buffer, then closes the stream |
| Client disconnects mid-stream | context cancels, subscriber goroutine exits, no buffer leak |
| Two clients stream the same running job | each gets full output, independently paced |
| Process writes nothing and exits 0 | stream returns EOF immediately |
| Server shuts down with jobs running | gRPC graceful stop drains in-flight RPCs; running children are SIGKILL'd. Documented, not configurable. |
| Process writes many GB | buffer grows; OOM risk. Accepted Level 4 limitation. |

## 9. Trade-offs and alternatives considered

- **In-memory output vs. spool to disk.** Memory is simpler and faster; disk is required for unbounded jobs. Memory for Level 4, with the OOM risk called out.
- **Combined output vs. separate stdout/stderr.** Combined is simpler at every layer. Chosen, with a forward-compatible path to tagged chunks.
- **SIGKILL vs. SIGTERM-then-SIGKILL.** SIGKILL is unambiguous and matches the "no assumptions about the process" framing. SIGTERM needs a grace period and complicates stop semantics. Revisit at Level 5 with cgroup-wide kill.
- **UUIDv4 vs. monotonic integer IDs.** UUIDs are not guessable and don't leak job count or order.
- **gRPC vs. custom protocol.** gRPC gives streaming, TLS plumbing, and codegen for free; nothing in our requirements would justify a custom transport.
- **SAN URI vs. CN for identity.** CN is deprecated for identity. SAN URI is the right choice.

## 10. Testing strategy

- **Unit tests on `pkg/worker`:**
  - `OutputBuffer`: replay from offset 0, blocking when caught up, EOF after close, context cancellation, single-writer/many-reader, race detector clean.
  - `Manager`: start/stop/status state transitions, killed vs. exited exit info, idempotent stop, ownership lookups.
- **Integration tests on `pkg/server`:** start the gRPC server in-process with test certs, run a real client, exercise each RPC including negatives — wrong cert fails the handshake, other-owner cert sees `NOT_FOUND`, unknown ID sees `NOT_FOUND`.
- **CLI smoke test:** shell script that runs the server, runs `workerctl` against it, asserts output of each subcommand.
- All tests run under `-race`.

## 11. Forward compatibility (Level 5 hooks)

Choices that keep Level 5 a localized change:
- `Manager.Start` is the single integration point for adding cgroup setup; it can grow a `Resources` parameter without changing the rest of the surface.
- `Stop` is one call site; replacing `process.Kill()` with `cgroup.Kill()` doesn't ripple.
- Output capture is independent of process supervision, so adding cgroups won't interact with the streaming code.
