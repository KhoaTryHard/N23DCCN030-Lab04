# Kiem thu thuat toan Bully trong leader_election/bully.py bang socket TCP that.
# Xac nhan luong OK, P4 thang khi P5 dung, P5 quay lai va cac tinh huong mat thong diep.
# Duoc unittest discover nap de chay kiem thu.

import contextlib
import io
import json
import tempfile
import time
import unittest
from pathlib import Path

from leader_election.bully import BullyNode
from leader_election.node import Config, Node
from leader_election.protocol import Message, ProtocolError, decode
from leader_election.runner import Cluster, run_demo
from leader_election.trace import Trace
from tests.test_integration import free_addresses

FAST = Config(
    heartbeat_interval=0.05,
    failure_timeout=0.3,
    socket_timeout=0.1,
    election_timeout=0.8,
    ok_timeout=0.25,
)
MEMBERS = (1, 2, 3, 4, 5)


class ConsoleTests(unittest.TestCase):
    def test_console_hides_heartbeat_but_log_keeps_it(self):
        output = io.StringIO()
        with tempfile.TemporaryDirectory() as directory:
            trace = Trace(directory)
            with contextlib.redirect_stdout(output):
                trace.emit(4, "HEARTBEAT_SEND", "HEARTBEAT -> P1")
                trace.emit(1, "RECV", "HEARTBEAT <- P4", message_type="HEARTBEAT")
                trace.emit(1, "RECV", "OK <- P4", message_type="OK")
            trace.close()
            text = (Path(directory) / "trace.log").read_text(encoding="utf-8")
        self.assertEqual(text.count("HEARTBEAT"), 3)
        self.assertNotIn("HEARTBEAT", output.getvalue())
        self.assertIn("RECV: OK <- P4", output.getvalue())


class OkMessageTests(unittest.TestCase):
    def test_ok_roundtrip_has_no_participants_or_leader(self):
        message = Message("OK", 4, 2, (2, 1))
        self.assertEqual(
            message.as_dict(),
            {"type": "OK", "sender_id": 4, "origin_id": 2, "election_id": (2, 1)},
        )
        self.assertEqual(decode(message.encode().rstrip(b"\n"), MEMBERS), message)

    def test_reject_invalid_ok(self):
        valid = Message("OK", 4, 2, (2, 1)).as_dict()
        for mutation in (
            {"sender_id": 2},
            {"sender_id": 1},
            {"sender_id": 9},
            {"election_id": [3, 1]},
            {"election_id": None},
            {"leader_id": 4},
            {"participants": [2, 4]},
        ):
            with self.subTest(mutation=mutation), self.assertRaises(ProtocolError):
                decode(json.dumps({**valid, **mutation}).encode(), MEMBERS)

    def test_ok_timeout_must_exceed_socket_timeout(self):
        with self.assertRaises(ValueError):
            Config(socket_timeout=0.4, ok_timeout=0.4)


class BullyTests(unittest.TestCase):
    def setUp(self):
        self.trace = Trace(console=False)
        self.cluster = None

    def tearDown(self):
        if self.cluster:
            self.cluster.close()
        self.trace.close()

    def start_cluster(self, node_class=BullyNode):
        self.cluster = Cluster(free_addresses(), self.trace, FAST, node_class)
        self.cluster.start()
        return self.cluster.wait_bootstrap()

    def events(self, event, start=0, **fields):
        return [
            record
            for record in self.trace.snapshot()[start:]
            if record["event"] == event
            and all(record.get(key) == value for key, value in fields.items())
        ]

    def crash_leader(self):
        self.cluster.crash(5)
        return next(
            index
            for index, record in enumerate(self.trace.snapshot())
            if record["event"] == "CRASH"
        )

    def wait_leader(self, leader, nodes, description):
        return self.cluster.wait_for(
            lambda views: all(
                views[node]["leader_id"] == leader and not views[node]["active_rounds"]
                for node in nodes
            ),
            6,
            description,
        )

    def test_bootstrap_elects_highest_and_every_lower_node_gets_ok(self):
        states = self.start_cluster()
        self.assertEqual({state["leader_id"] for state in states.values()}, {5})
        for node in range(1, 5):
            self.assertTrue(self.events("RECV", node=node, message_type="OK"))
        self.assertFalse(self.events("RECV", node=5, message_type="OK"))

    def test_required_demo_elects_p4_with_all_three_messages(self):
        result = run_demo(
            free_addresses(),
            self.trace,
            FAST,
            stability_window=0.25,
            failover_timeout=5,
            node_class=BullyNode,
        )
        self.assertTrue(result.passed, result.reason)
        self.assertEqual(result.leaders, {1: 4, 2: 4, 3: 4, 4: 4})
        records = self.trace.snapshot()
        crash = next(i for i, r in enumerate(records) if r["event"] == "CRASH")
        self.assertFalse(any(r["node"] == 5 for r in records[crash + 1 :]))
        for kind in ("ELECTION", "OK", "COORDINATOR"):
            self.assertTrue(self.events("RECV", crash, message_type=kind), kind)
        winners = self.events("NEW_LEADER", crash)
        self.assertEqual([record["node"] for record in winners], [4])
        self.assertIn("Timeout waiting for OK from P5", winners[0]["detail"])
        receivers = {
            r["node"] for r in self.events("RECV", crash, message_type="COORDINATOR")
        }
        self.assertEqual(receivers, {1, 2, 3})

    def test_only_lowest_node_detects_and_election_still_reaches_p4(self):
        class OnlyP1Detects(BullyNode):
            def _start_election(self, reason):
                if reason == "heartbeat-timeout" and self.node_id != 1:
                    return
                super()._start_election(reason)

        self.start_cluster(OnlyP1Detects)
        crash = self.crash_leader()
        self.wait_leader(4, range(1, 5), "P1 did not trigger a full Bully election")
        started = self.events("ELECTION_START", crash)
        self.assertEqual(started[0]["node"], 1)
        self.assertEqual({record["node"] for record in started}, {1, 2, 3, 4})
        received = {
            kind: len(self.events("RECV", crash, message_type=kind))
            for kind in ("ELECTION", "OK", "COORDINATOR")
        }
        self.assertEqual(received, {"ELECTION": 6, "OK": 6, "COORDINATOR": 3})

    def test_lost_coordinator_is_recovered_by_a_new_round(self):
        class DropFirstCoordinator(BullyNode):
            dropped = False

            def _receive(self, message):
                if (
                    self.node_id == 2
                    and message.type == "COORDINATOR"
                    and message.leader_id == 4
                    and not self.dropped
                ):
                    self.dropped = True
                    return
                super()._receive(message)

        self.start_cluster(DropFirstCoordinator)
        crash = self.crash_leader()
        self.wait_leader(4, range(1, 5), "P2 never learned the new leader")
        self.assertTrue(self.cluster.nodes[2].dropped)
        self.assertTrue(self.events("ELECTION_TIMEOUT", crash, node=2))
        self.assertEqual(len(self.events("NEW_LEADER", crash)), 1)

    def test_winner_crash_after_ok_is_handled_by_the_next_highest(self):
        class SilentWinner(BullyNode):
            def _declare_victory(self, reason):
                if self.node_id == 4:
                    self.crash()
                    return
                super()._declare_victory(reason)

        self.start_cluster(SilentWinner)
        crash = self.crash_leader()
        self.wait_leader(3, range(1, 4), "P3 did not replace the crashed P4")
        self.assertTrue(self.events("ELECTION_TIMEOUT", crash))

    def test_returning_p5_takes_leadership_back(self):
        self.start_cluster()
        self.crash_leader()
        self.wait_leader(4, range(1, 5), "P4 was not elected")
        old = self.cluster.nodes[5]
        returned = BullyNode(
            5, old.addresses, self.cluster.start_event, self.trace, FAST
        )
        self.cluster.nodes[5] = returned
        returned.start()
        states = self.wait_leader(5, MEMBERS, "P5 did not take leadership back")
        self.assertTrue(all(state["running"] for state in states.values()))
        deadline = time.monotonic() + 0.6
        while time.monotonic() < deadline:
            views = self.cluster.snapshots()
            self.assertEqual({view["leader_id"] for view in views.values()}, {5})
            time.sleep(0.02)

    def test_wrong_direction_messages_do_not_change_the_leader(self):
        node = BullyNode(3, free_addresses(), None, self.trace, FAST)
        sent = []
        node._send = lambda destination, message: sent.append((destination, message))
        node.leader_id = 5
        node._receive(Message("ELECTION", 4, 4, (4, 1), (4,)))
        self.assertEqual((node.leader_id, sent), (5, []))
        node._receive(Message("OK", 4, 3, (3, 7)))
        self.assertEqual((node.leader_id, sent), (5, []))
        node._receive(Message("COORDINATOR", 2, 2, (2, 1), (2,), 2))
        self.assertEqual(node.leader_id, 5)
        self.assertEqual(
            [(peer, message.type) for peer, message in sent],
            [(4, "ELECTION"), (5, "ELECTION")],
        )
        self.assertEqual(len(self.events("INVALID")), 2)
        self.assertEqual(len(self.events("IGNORED")), 1)

    def test_ring_node_ignores_ok(self):
        node = Node(2, free_addresses(), None, self.trace, FAST)
        node.leader_id = 5
        node._receive(Message("OK", 4, 2, (2, 1)))
        self.assertEqual(node.leader_id, 5)
        self.assertFalse(node.rounds)


if __name__ == "__main__":
    unittest.main()
