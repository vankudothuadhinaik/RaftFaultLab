# Protocol model and guarantees

RaftFaultLab models the core single-cluster Raft rules from [Ongaro and Ousterhout](https://raft.github.io/raft.pdf). It is a discrete-event implementation for studying protocol behavior, not a networked server.

## State per node

| State | Meaning |
| --- | --- |
| `current_term` | Highest election term observed by the node |
| `voted_for` | The candidate this node voted for in the current term |
| `log` | Ordered entries, each tagged with the term in which it was created |
| `commit_index` | Highest log index known committed |
| `last_applied` | Highest committed entry applied to the local key/value state |
| `next_index` / `match_index` | Leader-maintained replication progress for each peer |

Terms, votes, logs, commit indices, and applied values live in the node object. `crash()` removes a node from message handling; `restart()` reuses that state while resetting its role and volatile election timer. This models retained durable state abstractly. It does not simulate filesystems, torn writes, or storage barriers.

## Message flow

1. A follower whose seeded virtual election timer expires increments its term, votes for itself, and sends `RequestVote` messages.
2. A candidate becomes leader after collecting a majority. It initializes peer replication state and appends a current-term no-op entry.
3. The leader sends `AppendEntries` heartbeats and log suffixes. Followers validate the previous index and term, repair uncommitted conflicts, and reply with their match index.
4. A leader advances its commit index only when a majority has replicated an entry from its current term. It then notifies followers and applies committed key/value entries.
5. A node that observes a higher term becomes a follower. An isolated leader cannot gather a majority and therefore cannot commit its new entries.

The simulator delivers messages through a virtual-time queue ordered by delivery tick and send sequence. Delay ranges and election timeouts are seeded, so a seed reproduces the same event order on the same implementation version.

## Checked invariants

- At most one active leader exists in any term.
- A node never applies an entry beyond its commit index.
- A commit index never moves backwards during a run.
- Two nodes with a shared committed prefix have identical entries at every index in that prefix.
- If two logs contain an entry with the same index and term, their entries at that index must be identical.

The checker is an executable guardrail, not a formal proof of Raft correctness. Scenario tests exercise elections, log repair, majority failover, isolated leaders, dropped messages, and restarts.

## Event trace

Each JSONL row has a virtual `tick`, an `event` name, and event-specific fields. The trace records election starts and outcomes, protocol messages sent and delivered, commits, application, faults, crashes, and restarts. It contains synthetic keys and values only.

## Deliberate exclusions

RaftFaultLab does not implement membership reconfiguration, snapshot installation, pre-vote, linearizable reads, Byzantine fault tolerance, authentication, or physical networking. Results must not be treated as a production safety or availability guarantee.
