# RaftFaultLab

[![CI](https://github.com/vankudothuadhinaik/RaftFaultLab/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/vankudothuadhinaik/RaftFaultLab/actions/workflows/ci.yml)
![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![MIT License](https://img.shields.io/badge/License-MIT-green.svg)

**A deterministic Python lab for exploring Raft elections, log replication, and failover under controlled faults.**

RaftFaultLab advances virtual time instead of opening sockets or sleeping. Given the same seed and scenario, it produces the same ordered event trace. Partitions, dropped messages, and node restarts make failure cases repeatable and inspectable on a laptop.

> **Scope:** RaftFaultLab is an educational simulator, not a production consensus library. It does not provide network transport, durable disk I/O, membership changes, log snapshots, or production security.

## What it demonstrates

- Leader election with terms, one vote per term, randomized seeded election timeouts, and log freshness checks.
- AppendEntries replication, conflict repair, majority commit rules, and a small key/value state machine.
- Deterministic network delay, partitions, message drops, and crash/restart scenarios.
- Runtime checks for single-leader-per-term, commit-index monotonicity, committed-prefix agreement, and the log-matching property.
- JSON Lines traces that can be reproduced from a seed and inspected with ordinary tools.

## Architecture

![RaftFaultLab simulation architecture](docs/architecture.svg)

The simulator follows Raft’s separation of leader election, log replication, and safety. The implementation is informed by the [Raft paper](https://raft.github.io/raft.pdf). See the [protocol model and checked invariants](docs/protocol.md) and [model boundaries](#model-boundaries) for details.

## Run locally

Requires Python 3.11 or later. The runtime uses only the Python standard library.

```bash
git clone https://github.com/vankudothuadhinaik/RaftFaultLab.git
cd RaftFaultLab
python -m raft_fault_lab.cli demo --nodes 5 --seed 42 --trace artifacts/demo.jsonl
```

Or install the command-line entry point in editable mode:

```bash
python -m pip install -e .
raft-fault-lab demo --nodes 5 --seed 42 --trace artifacts/demo.jsonl
```

### Verified demo output

Captured from the checked-in implementation with Python 3.15.2:

```text
RaftFaultLab deterministic failover scenario
Cluster: 5 nodes | seed: 42 | virtual ticks: 142
Initial leader: n2
Majority failover leader: n1 (term 2)
Committed state converged: region=west on 5/5 nodes
Messages: 653 sent | 139 dropped by partition
Safety invariants: PASS
Trace: artifacts\demo.jsonl
```

`--seed` makes election timeouts and message delays repeatable. `--trace` writes the full event sequence as JSONL, including election, vote, append, commit, application, partition, and recovery events.

## Use as a Python module

```python
from raft_fault_lab import Cluster, ClusterConfig

cluster = Cluster(ClusterConfig(node_count=5, seed=7))
cluster.tick(40)
leader = cluster.leader()
assert leader is not None

entry_index = cluster.put(leader.node_id, "build", "green")
cluster.tick(12)
cluster.assert_invariants()
assert leader.commit_index >= entry_index
```

The cluster also exposes `partition(...)`, `heal()`, `drop_next_message(...)`, `crash(...)`, `restart(...)`, `check_invariants()`, and `export_jsonl()` for custom scenarios.

## Verification

Run the local checks with:

```bash
python -m compileall -q raft_fault_lab tests
python -m unittest discover -s tests -v
```

The suite covers leader election, replicated writes, majority-partition failover, deterministic replay, single-node commit, message loss recovery, crash/restart catch-up, partition validation, and invariant detection. GitHub Actions runs the same checks on Windows and Ubuntu with Python 3.11 through 3.15 and uploads one demo trace.

## Repository layout

```text
raft_fault_lab/
  cluster.py       Raft node state, message handling, commit rules, invariants
  demo.py          Reproducible majority-partition failover scenario
  model.py         Roles, log entries, and protocol messages
  network.py       Seeded virtual message delivery and fault controls
  cli.py           Command-line interface and JSONL trace export
tests/
  test_cluster.py  Protocol, failure, replay, and invariant checks
docs/
  architecture.svg System boundary and data flow
```

## Model boundaries

RaftFaultLab intentionally models only the core single-cluster protocol for learning and repeatable experiments. It currently omits:

- Real sockets, operating-system scheduling, and physical clock behavior.
- Durable storage and crash recovery from disk; a simulated restart retains the node object’s term, vote, log, and applied state.
- Joint-consensus membership changes, snapshots, log compaction, pre-vote, leases, and read-index semantics.
- Byzantine behavior, authentication, encryption, and any claim of production-grade fault tolerance.

These limits keep every scenario local and deterministic. They also mean the simulator must not be used to coordinate real services or data.

## Contributing

Focused bug reports and protocol-level improvements are welcome. Please include a deterministic seed, the smallest reproducing scenario, and the invariant or expected behavior involved. The project uses the standard library and `unittest`; no external service is required.

## License

MIT. See [LICENSE](LICENSE).
