from __future__ import annotations

import json
import unittest

from raft_fault_lab.cluster import Cluster, ClusterConfig
from raft_fault_lab.demo import run_failover_demo
from raft_fault_lab.model import LogEntry, Role


class ClusterTests(unittest.TestCase):
    def test_cluster_elects_one_leader_and_replicates_a_write(self) -> None:
        cluster = Cluster(ClusterConfig(node_count=5, seed=13))
        cluster.tick(40)
        leader = cluster.leader()
        self.assertIsNotNone(leader)
        self.assertEqual(1, len(cluster.leaders()))

        index = cluster.put(leader.node_id, "service", "ready")
        cluster.tick(12)

        self.assertGreaterEqual(leader.commit_index, index)
        self.assertEqual({"ready"}, {node.values["service"] for node in cluster.nodes.values()})
        cluster.assert_invariants()

    def test_majority_partition_fails_over_and_converges(self) -> None:
        cluster, result = run_failover_demo(nodes=5, seed=21)

        self.assertNotEqual(result.initial_leader, result.failover_leader)
        self.assertGreater(result.term_after_failover, 1)
        self.assertEqual(result.node_count, result.committed_replicas)
        self.assertEqual(5, len(cluster.nodes))
        self.assertTrue(all(node.values["region"] == "west" for node in cluster.nodes.values()))

    def test_seed_produces_identical_event_trace(self) -> None:
        first, first_result = run_failover_demo(nodes=5, seed=44)
        second, second_result = run_failover_demo(nodes=5, seed=44)

        self.assertEqual(first_result, second_result)
        self.assertEqual(first.export_jsonl(), second.export_jsonl())
        events = [json.loads(line) for line in first.export_jsonl().splitlines()]
        self.assertTrue(
            any(
                event.get("event") == "message_sent" and event.get("message") == "AppendEntries"
                for event in events
            )
        )

    def test_failover_scenario_is_stable_across_cluster_sizes_and_seeds(self) -> None:
        for nodes in (3, 5, 7):
            for seed in range(12):
                with self.subTest(nodes=nodes, seed=seed):
                    cluster, result = run_failover_demo(nodes=nodes, seed=seed)
                    self.assertEqual(nodes, result.committed_replicas)
                    cluster.assert_invariants()

    def test_isolated_leader_cannot_commit_and_discards_its_uncommitted_entry(self) -> None:
        cluster = Cluster(ClusterConfig(node_count=5, seed=52))
        cluster.tick(40)
        old_leader = cluster.leader()
        other_nodes = [node_id for node_id in cluster.node_ids if node_id != old_leader.node_id]
        cluster.partition([old_leader.node_id], other_nodes)

        stale_index = cluster.put(old_leader.node_id, "answer", "stale")
        cluster.tick(18)
        self.assertLess(old_leader.commit_index, stale_index)

        majority_leader = cluster.leader(node_ids=set(other_nodes))
        self.assertIsNotNone(majority_leader)
        committed_index = cluster.put(majority_leader.node_id, "answer", "committed")
        cluster.tick(12)
        self.assertGreaterEqual(majority_leader.commit_index, committed_index)

        cluster.heal()
        cluster.tick(50)
        cluster.assert_invariants()
        self.assertTrue(
            all(node.values.get("answer") == "committed" for node in cluster.nodes.values())
        )

    def test_single_node_cluster_commits_without_network(self) -> None:
        cluster = Cluster(ClusterConfig(node_count=1, seed=9))
        cluster.tick(20)
        leader = cluster.leader()
        self.assertIsNotNone(leader)
        index = cluster.put(leader.node_id, "mode", "solo")

        self.assertGreaterEqual(leader.commit_index, index)
        self.assertEqual("solo", leader.values["mode"])
        cluster.assert_invariants()

    def test_cluster_recovers_after_dropped_messages(self) -> None:
        cluster = Cluster(ClusterConfig(node_count=3, seed=3))
        cluster.drop_next_message(count=3)
        cluster.tick(60)

        self.assertIsNotNone(cluster.leader())
        self.assertGreater(cluster.network.dropped, 0)
        cluster.assert_invariants()

    def test_crashed_follower_catches_up_after_restart(self) -> None:
        cluster = Cluster(ClusterConfig(node_count=3, seed=31))
        cluster.tick(40)
        leader = cluster.leader()
        follower_id = next(node_id for node_id in cluster.node_ids if node_id != leader.node_id)
        cluster.crash(follower_id)
        index = cluster.put(leader.node_id, "version", "2")
        cluster.tick(10)
        self.assertGreaterEqual(leader.commit_index, index)

        cluster.restart(follower_id)
        cluster.tick(20)

        self.assertEqual("2", cluster.nodes[follower_id].values["version"])
        cluster.assert_invariants()

    def test_partition_requires_every_node_once(self) -> None:
        cluster = Cluster(ClusterConfig(node_count=3))
        with self.assertRaisesRegex(ValueError, "every node exactly once"):
            cluster.partition(["n1"], ["n2"])

    def test_invariant_checker_reports_committed_prefix_conflict(self) -> None:
        cluster = Cluster(ClusterConfig(node_count=2))
        first, second = cluster.nodes.values()
        first.log = [LogEntry(1, "key", "a")]
        second.log = [LogEntry(1, "key", "b")]
        first.commit_index = 1
        second.commit_index = 1

        self.assertTrue(
            any("committed prefix mismatch" in issue for issue in cluster.check_invariants())
        )

    def test_crashed_node_is_not_counted_as_leader(self) -> None:
        cluster = Cluster(ClusterConfig(node_count=3, seed=5))
        cluster.tick(40)
        old_leader = cluster.leader()
        cluster.crash(old_leader.node_id)

        self.assertEqual(Role.STOPPED, cluster.nodes[old_leader.node_id].role)
        self.assertNotIn(old_leader, cluster.leaders())


if __name__ == "__main__":
    unittest.main()
