# Core High Availability, Database Coordination, and Marron Jam P2P

**Reviewed:** 2026-12-03  
**Status:** Architecture proposal with accepted decisions and explicitly open implementation details  
**Scope:** Future architecture for Core HA, PostgreSQL placement/HA, distributed coordination, and Jam deployment/P2P. This document does not describe an implemented feature set.

## 1. Status and interpretation

Every decision in this document uses one of the following states:

- **Draft** — under discussion; not yet a proposal for approval.
- **Proposed** — a concrete proposal that has not been accepted.
- **Accepted** — the architectural direction was explicitly selected, but is not necessarily implemented.
- **Implemented** — verified in the repository revision being described.
- **Superseded** — replaced by a later decision.

Accepted does not mean implemented. A capability is marked Implemented only where the current code, migrations, tests, or runtime configuration demonstrate it. The implementation snapshot referenced here is the `codex/phase2-integration` branch reviewed on 2026-12-03, immediately before PR #2 merged that code into `main` later that day. This is historical context, not a current-branch pointer; see [Phase 2 integration status](../phase2/integration-status.md).

This document is an engineering design record in the Marron source repository. It is not a user guide and does not change the user-facing documentation repository.

## 2. Context and goals

Marron starts as a standalone Core backed by PostgreSQL, with Jam as an optional observer agent. The standalone installation must remain a complete and useful deployment. HA and Jam are optional extensions, not prerequisites for basic resource administration.

The future design aims to:

- Allow a deployment to run one Core or multiple Core nodes.
- Support two-node and three-node Core clusters without imposing a blanket feature restriction based only on node count.
- Keep one authoritative write history for managed state and distributed ownership.
- Distribute background work without allowing stale workers to persist results or continue authorized work.
- Allow PostgreSQL to be colocated with Core or operated independently, including a separately designed HA database deployment.
- Support Jam on managed hosts and on dedicated hosts, including mixed deployments.
- Allow Jam peers to exchange observations and relay permitted traffic without making a central Core a mandatory data path for all peer communication.
- Continue observation during Core outages and permit only bounded, pre-authorized autonomous actions.
- Avoid unnecessary network traffic whose only purpose is to repeatedly prove that nothing has changed.
- Preserve explicit boundaries between administrator-owned state, observed facts, desired state, and actions performed against external devices.

Non-goals for the initial implementation are automatic multi-master database merging, unrestricted autonomous infrastructure changes, mandatory Jam installation, and introducing a dedicated consensus system before a concrete requirement demonstrates that PostgreSQL-backed coordination is insufficient.

## 3. Decision history

### 3.1 Accepted architectural decisions

| Topic | Status | Accepted direction |
|---|---|---|
| Standalone operation | **Accepted** | One Core remains a supported, complete deployment. |
| Core HA size | **Accepted** | Support both two-Core and three-Core deployments. Do not gate all HA functionality solely on node count. |
| Core API model | **Accepted** | Core nodes may serve API traffic concurrently; background execution is coordinated separately. |
| Coordination authority | **Accepted** | PostgreSQL is the coordination authority. A dedicated consensus system is not a baseline dependency. |
| Database placement | **Accepted** | Flexible: colocated for simple deployments, independent/external for clustered deployments, and compatible with a separately operated HA database. |
| Jam optionality | **Accepted** | Core remains useful without any Jam process. |
| Jam topology | **Accepted** | Hybrid P2P: direct peer links, optional hierarchical aggregation, and policy-controlled relay paths. |
| Jam deployment | **Accepted** | Support both Jam on managed hosts and dedicated Jam nodes; allow both forms in one deployment. |
| Core outage behavior | **Accepted** | Jam uses Limited Autonomous behavior: observation continues and only explicitly pre-authorized bounded actions may continue. |
| Database replication | **Accepted** | Choose synchronous or asynchronous replication according to the deployment's required guarantees and operational trade-offs. |
| Jam local retention | **Accepted** | Retain a bounded Observation Cache in addition to queued events and the autonomous journal; retention and capacity are configurable. |
| Jam Coordinator selection | **Accepted at policy level** | Core assignment is the normal mode; conditional autonomous selection is allowed during disconnection. The safe election mechanism remains open. |

### 3.2 Alternatives considered

| Alternative | Outcome | Reason |
|---|---|---|
| Require three Core nodes for all HA features | Not selected | Two-node deployments should still gain API redundancy and DB-backed worker coordination where the database remains available. |
| Use Core-node majority consensus as the normal authority | **Superseded** | The selected coordinator is PostgreSQL. Three Core nodes do not independently create a safe write authority when the DB is unavailable. |
| Require a dedicated Raft/consensus cluster | Not selected as baseline | It adds another operational system and failure domain. Reconsider only if DB-backed coordination cannot meet a demonstrated requirement. |
| Give each Core its own writable database and merge later | Not selected | Concurrent independent histories create conflict and split-brain risks for Resource, IPAM, policy, and operation state. |
| Require an external database for every installation | Not selected | It makes the standalone deployment unnecessarily difficult. |
| Require all Jam agents to be installed on managed hosts | Not selected | Network devices and systems where an agent cannot be installed still need observation and adapter execution. |
| Require dedicated Jam nodes only | Not selected | Host-local observation is useful and avoids an extra server for small deployments. |
| Make Jam mandatory | Not selected | The Core must remain independently usable. |
| Stop all Jam behavior when Core is unreachable | Not selected | Local observation and explicitly delegated bounded recovery can remain useful during an outage. |
| Permit unrestricted Jam operations while disconnected | Not selected | A partitioned agent cannot safely infer global desired state or current authorization. |
| Use continuous full-state synchronization / high-frequency polling as the default | Not selected | Prefer change-driven events and deltas, with anti-entropy and snapshots when needed. |

### 3.3 Earlier proposal superseded by the selected DB coordinator

An earlier design exploration considered a three-Core majority for some coordination decisions. The later explicit selection of `Coordinator: db` supersedes that as the normal authority. Core membership may still be observed and reported, but Core-node majority is not a substitute for the PostgreSQL write authority. If PostgreSQL is unavailable, a Core majority alone must not authorize new writes or ownership transfers.

## 4. Target Core architecture

**Status: Accepted design direction; not implemented as a multi-Core runtime.**

Keep the Core as a modular monolith initially. The following are logical responsibility boundaries, not a requirement to split the executable into microservices.

### 4.1 Logical layers

1. **Core API layer**
   - REST API and future streaming endpoints.
   - Authentication, authorization, tenant policy, audit.
   - Resource, Relation, Network Model, IPAM, Operations, Maintenance, and map APIs.
   - Intended to support concurrent API-serving Core nodes.

2. **Core execution layer**
   - Discovery scheduling and adapter execution.
   - Background jobs, maintenance tasks, event processing, backup work.
   - Work is claimed through DB-backed leases or another explicitly reviewed ownership mechanism.
   - A worker must validate that it still owns the relevant execution right before committing results.

3. **Core coordination layer**
   - Persistent Core node identity and membership observations.
   - Lease acquisition, renewal, expiry, and handoff.
   - Generation/fencing values.
   - Cluster configuration and migration coordination.
   - PostgreSQL is the authority for these decisions.

A standalone Core runs all responsibilities locally. A cluster runs API-serving nodes concurrently and distributes eligible execution work. The same domain modules and database schema should be used in both modes.

### 4.2 Core node identity and status

**Status: Proposed.**

A future Core node record should include at least:

- Stable `node_id` (not reused after replacement).
- `cluster_id`.
- Public-key/certificate identity.
- Advertised endpoint(s).
- Software version and supported capabilities.
- Registration and last successful contact timestamps.
- Operational status.

Suggested statuses are `Online`, `Suspected`, `Unreachable`, `Offline`, and `Fenced`. In particular, Unreachable must not be treated as proof that a node is powered off. Network partitions and process failures are not equivalent.

Heartbeat intervals and timeout thresholds are **Draft**. Previously discussed ranges are examples only, not normative constants.

## 5. PostgreSQL placement and authority

### 5.1 Placement profiles

**Status: Accepted.**

Marron must not require one fixed physical placement for PostgreSQL.

| Profile | Placement | Intended use |
|---|---|---|
| Local / colocated | PostgreSQL runs as a separate service on the same host as a single Core | Standalone and small installations |
| Colocated cluster | PostgreSQL is placed on a host that also runs a Core node | Cost-sensitive deployments, with an explicitly understood shared failure domain |
| External | Core nodes connect to an independently operated PostgreSQL service | Recommended default for multi-Core deployments |
| HA database | PostgreSQL Primary/Standby or another supported PostgreSQL HA arrangement | Deployments requiring database-level failure tolerance |

“Local” does not mean embedding a database engine inside the Core process. PostgreSQL remains a separate service.

For a multi-Core deployment, External is the recommended profile because colocating the only database with one Core host creates a shared failure domain. This is a recommendation, not a prohibition.

### 5.2 Single authoritative write history

**Status: Accepted.**

All Core nodes in one cluster use the same authoritative PostgreSQL write history. The following remain authoritative in the database:

- Tenant-scoped Resource and Relation identity.
- Network Model and IPAM state.
- Desired State and policy.
- Discovery authorization and persisted observations.
- Operations plans, approvals, execution state, resource protections, and locks.
- Core coordination state, leases, and fencing generations.
- Maintenance/work records and audit history.

Do not introduce per-Core writable copies of managed state that are later merged. A future read replica may serve explicitly stale-tolerant queries, but writes and consistency-sensitive reads use the primary.

### 5.3 DB outage behavior

**Status: Accepted safety direction.**

If the Core cannot reach the authoritative database:

- Do not accept new managed-state or IPAM writes.
- Do not acquire new distributed work ownership.
- Do not begin new Operations runs.
- Do not assume an in-flight external device action failed merely because the Core lost its DB connection.
- Do not automatically replay an uncertain external action.
- Read-only responses may be served only from data whose staleness is clearly understood.
- Jam may continue local observation and actions that were explicitly delegated before the outage.

Core-local writable databases and automatic merge-on-reconnect are not part of this design.

### 5.4 Database connection and configuration

**Status: Proposed.**

The current implementation reads one `MARRON_DATABASE_URL`. Future deployment configuration should allow the database to be colocated or external without changing domain behavior. Connection-pool sizing, TLS requirements, timeouts, retry behavior, read-replica routing, and failover endpoint discovery need separate operational specifications.

A future read replica is optional and must not become an implicit source for lease validation or any operation that requires current ownership.

## 6. Database replication and failover

### 6.1 Replication choice

**Status: Accepted.**

Allow synchronous and asynchronous PostgreSQL replication according to deployment requirements.

- Synchronous replication is appropriate where reducing acknowledged-write loss is more important than write availability/latency during replica failure.
- Asynchronous replication may be selected where latency or availability trade-offs are preferred, with an explicitly documented non-zero potential data-loss window.
- The selected mode, number of synchronous standbys, failover policy, and recovery objective must be visible in deployment documentation.

Neither mode by itself guarantees safe failover. The database HA layer must fence the former primary so it cannot continue accepting writes after promotion of a new primary.

### 6.2 Failover safety

**Status: Accepted safety requirement; mechanism Proposed.**

Before Core resumes writes after a database promotion:

1. The old primary must be prevented from accepting writes.
2. The promoted primary must be confirmed authoritative.
3. The replication/failover policy's data-loss implications must be known.
4. Lease and fencing state must be checked for rollback or lost acknowledged updates.
5. Core nodes must reconnect through the configured authoritative endpoint.
6. Uncertain Operations must be reconciled against actual device state rather than replayed blindly.

Asynchronous replication can lose recent transactions during promotion. If a lease acquisition or generation increment was acknowledged on the old primary but is absent from the promoted database, a database-only fencing value may not be sufficient. The HA procedure must address this explicitly; Core must not infer safety merely from a successful TCP reconnection.

The specific PostgreSQL HA manager, topology, synchronous-commit settings, witness design, and automatic/manual promotion policy are **Draft**. Marron should define a database HA contract rather than hard-code one external HA product.

## 7. DB-backed distributed coordination

### 7.1 Common lease contract

**Status: Accepted design direction; not implemented as a shared abstraction.**

Converge existing ownership mechanisms toward a common lease contract. A candidate record contains:

| Field | Meaning |
|---|---|
| `lease_id` | Lease identity |
| `scope_type` | Type of protected work or resource |
| `scope_id` | Identifier of that scope |
| `owner_node_id` | Current Core owner |
| `generation` | Monotonically increasing ownership generation |
| `acquired_at` | Acquisition time |
| `expires_at` | Expiry time |
| `updated_at` | Last renewal time |

The database clock is authoritative for expiry checks. Acquisition, renewal, release, and expired-lease takeover must be atomic database operations. A new owner receives a strictly newer generation. An old owner cannot renew or commit under an obsolete generation.

Do not force all work into one global lease. Use the smallest practical scope: for example, an individual Discovery Authorization, a Resource/Operation lock, or a separately bounded background task.

### 7.2 Fencing

**Status: Accepted safety requirement; adapter support Proposed.**

Lease expiry alone does not stop an old process that is still running or has lost its database connection. A fencing generation must accompany work ownership.

- Core persistence paths validate owner and generation in the same transaction as the writes they protect.
- Worker callbacks and delayed completions must be rejected if their ownership is stale.
- Where an Adapter or target system supports fencing, pass and validate the generation at the execution boundary.
- Where the external device cannot validate fencing, recheck authorization and target identity immediately before each phase, verify after the action, and do not blindly retry an uncertain action.
- If ownership cannot be established, stop automatic execution and require reconciliation.

A DB fencing token cannot retroactively cancel a command already accepted by a device. This limitation must remain explicit in Operation safety analysis.

### 7.3 Existing lease mechanisms and migration

**Status: Implemented for current narrow scopes; common model Accepted but not implemented.**

The Phase 2 merge snapshot contains:

- Discovery Authorization scheduling with a lease timestamp and UUID owner token.
- Transactional row locking and validation of the unexpired owner token when persisting success/failure observations, snapshots, drift, and scheduler state.
- A PostgreSQL race test in which Worker B reclaims an expired lease and stale Worker A writes are rejected.
- Operations Resource locks with an expiry timestamp and a 15-minute renewal heartbeat while an operation runs.

These are useful foundations, not a complete cluster coordination layer. Discovery and Operations currently have different ownership models. The Operations lock schema does not yet provide the proposed common owner-node/generation fencing contract. There is no verified sustained multi-Core runtime test.

Migration should be incremental: preserve the current Discovery authorization scope and Operations Resource scope, introduce a common contract, then migrate each consumer with regression tests. Do not weaken existing transactional checks during the refactor.

### 7.4 Core membership and quorum

**Status: Accepted that DB is authoritative; detailed membership model Proposed.**

Two or three Core nodes can serve APIs and share DB-backed work coordination. Core count alone does not determine whether the database is authoritative.

- Two Core nodes can provide API redundancy and worker handoff while PostgreSQL is reachable.
- Three Core nodes can improve host-level redundancy and scheduling capacity.
- A third Core does not replace database HA.
- Two Core nodes must not invent a majority decision when the database is unreachable.
- Three Core nodes must not use a local majority to override the database's write authority.

No separate Core Raft cluster is required by the accepted baseline.

### 7.5 Migration coordination

**Status: Proposed.**

Multiple Core nodes must not race to run schema migrations. Before multi-Core deployment is considered supported, define a single migration authority or DB-backed migration lock, startup behavior while a migration is in progress, compatibility rules for rolling upgrades, and recovery after an interrupted migration. The exact lock/runner mechanism is not selected here.

## 8. Operations and maintenance under HA

**Status: Existing single-Core workflows Implemented; cluster-wide fencing extensions Accepted/Proposed as noted.**

Preserve the current Operations lifecycle:

`Desired State -> Plan -> Preview -> Approval -> Apply -> Verify -> Result / optional Rollback`

Preserve Plan digest validation, per-target authorization binding, separate approval where required, precondition checks, backup handling, and Resource Protection.

Future HA requirements:

- An Operation must have one authoritative owner for each protected Resource scope.
- A new Core must inspect the persisted run state before deciding whether to resume, fail, or reconcile.
- A stale Core must not commit progress after ownership has moved.
- A database outage during an external action creates an uncertain result; the action must be verified before retry.
- Maintenance protection and operation locks must continue to exclude conflicting work across all Core nodes.
- WorkPlan/Maintenance state must be durable and visible to all Core nodes.

The proposed common fencing token and generation should be added without changing the current meaning of Preview, approval, Apply, Verify, Rollback, or Resource Protection. Cross-resource atomicity for external device changes is not implied by database transactions.

## 9. Marron Jam deployment model

### 9.1 Both host and dedicated deployment

**Status: Accepted.**

Jam supports both deployment forms, and a single installation may mix them.

**Host Jam** runs on a managed server. It is suitable for host-local observation and operations that require local access to OS interfaces or services.

**Dedicated Jam** runs on a separate host. It is suitable for observing network devices and other agentless targets through approved Adapters, aggregating observations, and providing an optional relay point.

Neither form is inherently privileged or trusted more than the other. Deployment form is not an authorization grant.

### 9.2 Role and placement separation

**Status: Accepted.**

Separate the deployment descriptor from capabilities. A candidate Jam identity includes:

- `agent_id` and `cluster_id`.
- Host identity and `deployment_type` (`host` or `dedicated`).
- Public key/certificate and enrollment status.
- Software version.
- Advertised network interfaces/endpoints.
- Granted capabilities and resource scope.
- Relay policy and last contact.

Capabilities are independently granted. At minimum distinguish:
1. Connect to peers.
2. Receive peer information.
3. Publish peer information.
4. Relay permitted traffic.
5. Observe a Resource.
6. Execute a Discovery Adapter.
7. Perform an explicitly bounded operation.

A peer connection alone never grants Resource observation or operation permission. A Dedicated Jam is not automatically a coordinator; a Host Jam may be a relay or coordinator candidate if explicitly permitted.

One Jam identity per host is the initial deployment default. Multiple Jam instances on one host are a future extension requiring distinct identities and explicit isolation.

### 9.3 Installation forms

**Status: Proposed.**

Potential packaging forms include Linux packages, Docker containers, and later platform-specific services/appliances. The transport, identity, capability, and local-store contracts should be independent of packaging.

Container deployment must request only the host/network access required by the selected Adapter. Do not solve adapter limitations by making the default Core or Jam container privileged or host-networked without a separate threat-model review.

## 10. Jam P2P topology and peer discovery

### 10.1 Hybrid topology

**Status: Accepted.**

Use a hybrid network:
- Direct Jam-to-Jam connections where routing and policy allow.
- Optional site/VLAN-level aggregation.
- Policy-controlled relays for otherwise unreachable peers.
- No mandatory central relay for all traffic.

A coordinator is an elected/assigned responsibility, not a permanently special Jam product role. If no safe coordinator is available, agents continue the subset of work that does not require one.

### 10.2 Peer discovery

**Status: Proposed.**

Candidate discovery mechanisms:
- Bootstrap peers supplied by Core.
- Static peer configuration.
- mDNS for local-link discovery.
- Peer exchange from already authenticated peers.
- Optional site coordinator or relay discovery.

Discovery results are untrusted hints. A peer must prove its identity through enrolled credentials/certificates before any data or capability is accepted. Network visibility does not imply authorization.

### 10.3 Network and VLAN awareness

**Status: Accepted design principle; implementation Proposed.**

The Network Model can inform candidate path selection, but a VLAN label does not prove reachability. Actual peer connection decisions must account for routing, ACLs, firewall rules, NAT, VPN policy, and observed connectivity.

Candidate path preference:
1. Allowed direct same-network path.
2. Allowed routed direct path.
3. Allowed VPN path.
4. Explicitly permitted relay path.
5. No connection if policy forbids all paths.

Do not create a peer connection through a forbidden network path merely because it is technically reachable.

### 10.4 Relay behavior

**Status: Accepted design principle; protocol Proposed.**

Relay is an explicitly granted capability. Separate opaque encrypted forwarding from any aggregation function that is allowed to inspect or summarize data. A relay should not silently modify end-to-end protected messages. Relay failure must not stop direct links that remain available.

The wire protocol, transport (including whether QUIC/TLS or a TCP/TLS fallback is used), message encoding, relay authentication, and maximum relay resource consumption remain **Draft**.

## 11. Jam observation and synchronization

### 11.1 Local store

**Status: Accepted.**

Jam maintains a bounded local store for:
- Agent identity and peer cache.
- Capability cache and policy version.
- Observation cache.
- Pending event queue.
- Autonomous operation journal.
- Per-peer/per-stream sequence and synchronization cursors.
- Deduplication receipts.

This is not a writable replica of the Core's Resource/IPAM database. Core remains authoritative for managed state.

Retention period, byte quota, queue quota, and eviction policy are configurable. Observation cache may be evicted or refreshed before important unsent events or operation results. Never silently discard an unsynchronized operation result or security-critical event; when capacity is exhausted, raise an explicit degraded/error condition and apply backpressure.

### 11.2 Event and delta synchronization

**Status: Accepted design direction; schema Proposed.**

Prefer change-driven Event + Delta synchronization with anti-entropy repair.

A candidate event envelope includes:
- Event ID.
- Agent ID.
- Resource ID or authorized scope.
- Per-agent sequence.
- Observed and received timestamps.
- Schema version.
- Event type and payload.
- Signature or authenticated transport context.

Use sequence gaps and reconciliation cursors to detect missing events. Send a full snapshot on first synchronization, detected inconsistency, or explicit recovery—not continuously. Deduplicate repeated events. Preserve source, observation time, receive time, and provenance.

When multiple Agents observe the same Resource, do not use arrival time as a universal last-write-wins rule. Store observation source, timestamps, version, attribute, and confidence/provenance. Core applies the established reconciliation policy; Jam observations do not directly overwrite administrator-owned identity or Desired State.

### 11.3 Traffic discipline

**Status: Accepted design principle; exact policy Proposed.**

- Send policy changes when policy changes.
- Send observations on meaningful change or configured collection interval.
- Use heartbeat when ordinary traffic does not already demonstrate liveness.
- Aggregate low-priority events where this preserves meaning.
- Deliver critical security and operation-result events promptly.
- Use delta sync during normal operation and snapshots only when necessary.
- Apply queue and bandwidth limits to relays and peers.

Exact heartbeat intervals, aggregation thresholds, event priority rules, maximum bandwidth, and cache retention are not fixed in this decision.

## 12. Limited Autonomous behavior

### 12.1 Modes

**Status: Accepted.**

Jam should distinguish:
- `Connected`: Core connectivity and policy synchronization are healthy.
- `Degraded`: Some connectivity or services are unavailable, but Core authority is still reachable where required.
- `Autonomous Limited`: Core authority is unavailable; only observation and explicitly delegated bounded actions may continue.
- `Recovery`: connectivity has returned and pending records are being reconciled.

Evaluate connectivity per Jam/site/scope. One isolated site must not force unrelated sites into Autonomous Limited mode.

### 12.2 Action levels

**Status: Accepted.**

| Level | Example | During Core outage |
|---|---|---|
| Observation | Read status, collect telemetry, record logs, exchange permitted observations | Allowed |
| Bounded operation | Restart one named service or execute a pre-defined recovery action | Only with a valid pre-issued capability and within its limits |
| Global operation | Change VLAN/IPAM, delete Resources, change multi-device configuration, alter cluster-wide policy | Not allowed; Core authority required |

A pre-issued capability should be scoped to Agent, Resource, allowed action, denied action, maximum count, validity window, policy version, and signature. The exact capability format and revocation semantics remain Proposed.

### 12.3 Preventing duplicate actions

**Status: Accepted safety requirement; delegation mechanism Proposed.**

A disconnected Primary Jam must not automatically cause a Backup Jam to perform the same action merely because the Primary is unreachable. A capability should define the authorized executor and any permitted handoff condition.

If safe ownership cannot be established during a partition, do not execute the action. Device-side fencing is preferred where available. For devices without fencing support, use narrowly scoped idempotent actions, local journaling, post-action verification, and explicit reconciliation. Do not claim exactly-once external device execution.

### 12.4 Autonomous journal and recovery

**Status: Accepted.**

Journal each bounded action with identifiers, capability reference, Agent and Resource scope, action, start/end time, result, and observed post-state.

On reconnection:
1. Submit queued events and journal entries.
2. Validate Agent identity and the authority under which the action was taken.
3. Deduplicate by stable event/operation identifiers.
4. Re-read the current target state.
5. Compare actual state with Core Desired State and the journal.
6. Reconcile explicitly; never blindly convert a Jam journal entry into a Desired State update.

## 13. Jam Coordinator selection during Core disconnection

**Status: Accepted at policy level; safe election algorithm Draft.**

Normal behavior: Core assigns a coordinator for a defined site/scope and records the intended role. During disconnection, conditional automatic selection may occur only within a previously authorized scope.

Important safety constraint: if Core and PostgreSQL are both unreachable, Jam agents cannot obtain a new DB-backed generation. A generic peer election over a partitioned network can produce two apparent winners. Therefore this document does **not** claim that arbitrary automatic election is already safe.

Before enabling autonomous coordinator election, select and verify one of the following kinds of safety mechanism:
- Pre-delegated, non-overlapping election authority with bounded validity and an unambiguous scope.
- A reachable quorum/witness or other independent authority.
- A deterministic no-election fallback when uniqueness cannot be proven.

The chosen mechanism must prevent two network partitions from independently authorizing conflicting coordinators. Until then, the safe fallback is to retain the last valid assignment only within its explicitly bounded authority or operate without a coordinator.

## 14. Failure and recovery scenarios

The following are design expectations, not claims of verified implementation.

| Scenario | Expected safe behavior |
|---|---|
| One Core process stops; DB remains healthy | Another Core may acquire expired work leases and serve API traffic. Stale owner writes are rejected. |
| Two Core nodes lose peer-to-peer connectivity but both reach the same DB | DB ownership determines which worker owns each lease; no independent Core majority is needed. |
| All Core nodes stop; DB remains available | Jam observation continues; only pre-authorized bounded actions may continue. |
| All Core nodes and DB are unavailable | Jam local observation continues. No new DB-backed ownership is invented. Coordinator election is restricted by the unresolved safe-election rules above. |
| PostgreSQL primary fails | Core writes pause until DB HA has fenced the old primary and established the new authoritative primary. |
| Async DB promotion loses recent acknowledged state | Core must not assume old lease/generation history survived; re-establish safe ownership and reconcile uncertain operations. |
| Jam peer link fails | Other direct links remain active; permitted relay paths may be used. |
| Dedicated Jam/relay stops | Agents use remaining permitted paths or continue locally. |
| Site/VLAN network changes | Re-evaluate actual reachability and policy; do not trust VLAN membership as proof of connectivity. |
| Jam reconnects after autonomous work | Journal and observations are validated, deduplicated, and reconciled against current target state. |

Recovery correctness is as important as failure detection. Old owners, expired capabilities, stale peer state, and uncertain external actions must not become active again merely because connectivity returns.

## 15. Logical data model candidates

**Status: Proposed; not migration specifications.**

Potential coordination entities:
- `core_nodes`: stable Core identity and registration.
- `cluster_settings`: cluster-wide settings and policy versions.
- `coordination_leases`: current scoped lease ownership.
- `coordination_lease_history`: bounded/audited ownership transitions.
- Existing `operation_resource_locks`: migrate toward common owner/generation semantics.
- Existing Discovery Authorization lease fields: migrate toward the common lease contract without weakening current transactional checks.

Potential Jam entities:
- `jam_agents`: existing identity, with future deployment and network metadata.
- `jam_agent_capabilities`: independently granted permissions.
- `jam_peer_links`: peer relationship/cache.
- `jam_sync_cursors`: sequence and delta positions.
- `jam_event_receipts`: deduplication receipts.
- `jam_enrollment_tokens`: existing one-time enrollment mechanism, extended only if required.

Observation and autonomous journal storage layout, indexes, partitioning, and retention are not decided. Avoid placing high-frequency telemetry in the Resource registry tables.

## 16. Implementation status and compatibility with current code

This section is a point-in-time status for `codex/phase2-integration` at head `bd73076bf263d4bfbd0569f7904cc4398703c049`, reviewed on 2026-12-03 before PR #2 merged it into `main`. It documents that historical implementation snapshot, not the current branch or Phase 3 status.

### 16.1 Implemented

- **Core foundation:** Rust modular monolith, Tokio, Axum, SeaORM, PostgreSQL, explicit migrations, Docker Compose.
- **Authoritative persistence:** PostgreSQL is required and stores tenant-scoped Resource, Relation, Network Model, IPAM, Discovery, Operations, and audit data.
- **Backup/restore:** PostgreSQL logical backup and safe restore scripts exist. Recovery-check uses isolated fixture databases; production recovery objectives and actual deployment restore validation remain operational work.
- **Jam baseline:** Optional observer-only Jam enrollment, one-time expiring token, agent identity, heartbeat, capability reporting, and revocation.
- **Discovery coordination:** Per-Authorization lease timestamp and UUID owner token, transactional owner validation for success/failure persistence, and a PostgreSQL stale-owner race test.
- **Operations coordination:** Resource-level execution locks with lease expiry and 15-minute heartbeat renewal while a run is active; Resource protection prevents conflicting work.
- **Operations safety:** Plan digest, target authorization fingerprinting, approval checks, and phase-specific revalidation are documented and tested in the Phase 2 merge baseline.

### 16.2 Not implemented

- Multiple Core nodes operating as a supported HA cluster.
- Common coordination lease service across Discovery, Operations, migrations, and other workers.
- Common monotonic generation/fencing contract across Core and Adapter execution.
- Core node registry/membership and HA-aware API routing.
- Multi-Core rolling migration coordination.
- Configurable Local/External/HA PostgreSQL deployment profiles in the Core.
- Database primary promotion/fencing integration and documented DB HA contract.
- Jam P2P, peer discovery, direct peer transport, relay, event/delta synchronization, or site aggregation.
- Host Jam and Dedicated Jam as two supported deployment profiles. The current optional observer-only Jam is not yet the full deployment model described here.
- Jam local Observation Cache, durable event queue, autonomous journal, and bounded offline operations.
- Limited Autonomous capabilities and safe disconnected Coordinator election.

### 16.3 Compatibility rules

- Keep Jam optional and keep its current observer-only authorization boundary until the future capability model is implemented and reviewed.
- Do not expose infrastructure-changing Jam APIs merely because P2P transport is added.
- Preserve Discovery lease owner checks and Operations target pinning during any coordination refactor.
- Do not claim current Operations locks already implement the proposed generation/fencing model.
- Keep PostgreSQL as the single write authority; do not add per-Core writable state stores.
- Keep backup/restore independent of HA and validate restore before relying on HA as a recovery strategy.
- Do not change current Adapter privilege/container boundaries to make Jam deployment easier without a separate security review.

## 17. Suggested implementation order and dependencies

This is a **Proposed** sequence, not an approved release schedule.

0. **Backup and recovery baseline** — validate backup/restore against the intended deployment storage and define recovery objectives before HA.
1. **Coordination foundation** — Core identity, common lease contract, generation/fencing, expiry and takeover tests.
2. **Existing worker migration** — integrate Discovery and Operations without regressing their current safety tests.
3. **Core HA** — node lifecycle, active API serving, distributed workers, failover behavior, rolling upgrade/migration coordination.
4. **Jam runtime foundation** — identity, enrollment, capability model, local store, event queue, Observation Cache.
5. **Jam P2P** — authenticated peer discovery, secure direct transport, hybrid topology, event/delta sync, relay policy.
6. **Limited Autonomous** — delegated capability, bounded execution, journaling, disconnection safety, recovery reconciliation.
7. **Database HA and advanced resilience** — DB promotion/fencing, sync/async profiles, multi-site recovery, sustained failure testing.

Dependencies:
- Core HA depends on common coordination/fencing and a defined migration strategy.
- Safe Core HA depends on a separately defined PostgreSQL availability/authority contract.
- Jam P2P depends on stable Agent identity, enrollment, authorization, and local persistence.
- Limited Autonomous depends on capability delegation, journaling, and a proven no-double-execution model.
- Autonomous Coordinator election cannot be enabled until its split-brain safety mechanism is selected and tested.

## 18. Required verification before claiming HA support

At minimum, add automated tests for:
- Concurrent lease acquisition by multiple Core nodes yields one owner.
- Expired lease takeover increments generation.
- Old owner cannot renew, persist, or continue an authorized phase after takeover.
- Discovery and Operations retain their current stale-owner/target-change protections after migration.
- DB disconnect blocks new managed writes and new distributed work.
- DB failover fences the former primary and does not resurrect stale lease generations.
- Uncertain external actions are reconciled instead of blindly retried.
- Two-Core and three-Core sustained integration deployments survive node loss and restart.
- Concurrent migration attempts are serialized.
- Jam Host and Dedicated deployment identities can coexist in one cluster.
- Unenrolled or unauthorized peers cannot exchange protected data or operate Resources.
- Relay failure does not interrupt still-reachable direct peers.
- Event delivery is deduplicated and sequence gaps trigger bounded repair.
- Local queue exhaustion is explicit and does not silently discard critical operation/security records.
- Limited Autonomous actions enforce target, action, count, and expiry bounds.
- Partitioned Jam peers cannot independently obtain conflicting coordinator authority.
- Recovery from Core/DB/network outage reconciles observations and journals without duplicating external actions.

Unit and database race tests alone do not prove sustained multi-node behavior. A real multi-Core test environment and controlled network-partition tests are required before describing Core HA or Jam P2P as production-ready.

## 19. Open decisions

The following remain **Draft** or **Proposed** and must not be treated as accepted implementation requirements:

- Core heartbeat and failure-detection intervals.
- Lease duration, renewal cadence, and scope granularity.
- Exact Core node membership and replacement lifecycle.
- Common lease schema and migration path from existing Discovery/Operations locks.
- Fencing behavior for Adapters and devices that cannot validate a token.
- Migration lock and rolling-upgrade compatibility policy.
- Supported PostgreSQL versions and supported DB HA topologies.
- Synchronous replication quorum, async RPO, promotion automation, and former-primary fencing mechanism.
- Read-replica routing and stale-read policy.
- Jam wire protocol, transport, encoding, and certificate rotation.
- Peer discovery precedence and mDNS policy.
- Jam local-store technology, retention periods, queue quotas, and eviction rules.
- Event schema, sequence scope, anti-entropy algorithm, and snapshot thresholds.
- Relay quotas, encryption boundaries, and aggregation permissions.
- Exact delegated capability format, revocation, expiry, and handoff semantics.
- Safe Jam Coordinator election during a complete Core/DB outage.
- Multi-site operation and WAN partition guarantees.
- Deployment packaging and Windows support.
- HA service-level objectives, recovery time objective, and recovery point objective.

## 20. Related source documents

- [Architecture decisions](../../ARCHITECTURE.md) — foundational accepted decisions and links to this future architecture.
- [Phase 2 integration status](../phase2/integration-status.md) — implementation boundaries and verification for the Phase 2 merge baseline.
- [Adapter contract](../phase2/adapter-contract.md) — current adapter boundary and capability behavior.
- [Network Model contract](../phase2/network-model-contract.md) — current Resource/network identity and network invariants.
- [Operations and map contract](../phase2/operations-map-contract.md) — current Plan/Preview/Apply/Verify/Rollback, protection, and map behavior.
