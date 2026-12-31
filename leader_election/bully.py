# Hien thuc thuat toan Bully tren cung nen socket, heartbeat va timeout cua node.py.
# Dung ELECTION, OK, COORDINATOR trong protocol.py; moi node chi tu quyet dinh theo thong diep nhan.
# Duoc runner.py khoi tao khi chay --algorithm bully (mac dinh).
# tests/test_bully.py kiem tra luong OK, node thang cuoc va cac tinh huong mat thong diep.

import time

from .node import Node
from .protocol import Message

WAITING_OK = "waiting-ok"
WAITING_COORDINATOR = "waiting-coordinator"


class BullyNode(Node):
    # Mot ELECTION den tre co the mo them mot vong ngan sau khi da co leader.
    settle_seconds = 0.3

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.higher = tuple(peer for peer in self.members if peer > self.node_id)
        self.lower = tuple(peer for peer in self.members if peer < self.node_id)
        self.victory_round = None

    def _send(self, destination, message):
        fields = message.as_dict()
        fields.pop("type")
        fields.pop("participants", None)

        def finished(success, reason):
            self.trace.emit(
                self.node_id,
                "SEND" if success else "SEND_FAILED",
                f"{message.type} -> P{destination}"
                + (f" ({reason})" if reason else ""),
                message_type=message.type,
                destination=destination,
                **fields,
            )

        self.transport.send(self.addresses[destination], message, finished)

    def _start_election(self, reason):
        if self.own_round is not None:
            return
        self.local_counter += 1
        round_id = (self.node_id, self.local_counter)
        self.own_round = round_id
        self.own_deadline = time.monotonic() + self.config.ok_timeout
        self.rounds[round_id] = WAITING_OK
        targets = ", ".join(f"P{peer}" for peer in self.higher) or "no higher ID"
        self.trace.emit(
            self.node_id,
            "ELECTION_START",
            f"{reason}; ELECTION -> {targets}",
            election_id=round_id,
        )
        if not self.higher:
            self._declare_victory("Highest ID in the group")
            return
        for peer in self.higher:
            self._send(
                peer,
                Message(
                    "ELECTION", self.node_id, self.node_id, round_id, (self.node_id,)
                ),
            )

    def _declare_victory(self, reason):
        round_id = self.own_round
        self.leader_id = self.node_id
        self.next_heartbeat = 0.0
        self.victory_round = round_id
        self.trace.emit(
            self.node_id,
            "NEW_LEADER",
            f"{reason}; P{self.node_id} is the leader",
            election_id=round_id,
            leader_id=self.node_id,
        )
        self._finish_round()
        self._announce(self.lower)

    def _announce(self, destinations):
        for peer in destinations:
            self._send(
                peer,
                Message(
                    "COORDINATOR",
                    self.node_id,
                    self.node_id,
                    self.victory_round,
                    (self.node_id,),
                    self.node_id,
                ),
            )

    def _finish_round(self):
        if self.own_round is None:
            return
        round_id, self.own_round = self.own_round, None
        self.rounds.pop(round_id, None)
        self.completed.append(round_id)
        self.trace.emit(
            self.node_id,
            "ROUND_COMPLETE",
            f"Leader is P{self.leader_id}",
            election_id=round_id,
            leader_id=self.leader_id,
        )

    def _receive(self, message):
        if self.stop_event.is_set():
            return
        sender = message.sender_id
        fields = message.as_dict()
        fields.pop("type")
        fields.pop("participants", None)
        self.trace.emit(
            self.node_id,
            "RECV",
            f"{message.type} <- P{sender}",
            message_type=message.type,
            source=sender,
            **fields,
        )
        if message.type == "HEARTBEAT":
            if sender == self.leader_id:
                self.last_heartbeat = time.monotonic()
            elif sender < self.node_id:
                # Node ID nho hon khong duoc lam leader khi node nay con chay.
                self._bully(self.lower, f"P{sender} claims leadership")
            return
        if message.type != "OK" and message.origin_id != sender:
            self.trace.emit(
                self.node_id, "INVALID", f"{message.type} was not sent by its origin"
            )
            return
        if message.type == "ELECTION":
            self._on_election(message)
        elif message.type == "OK":
            self._on_ok(message)
        elif sender < self.node_id:
            self.trace.emit(
                self.node_id, "INVALID", f"COORDINATOR from lower ID P{sender}"
            )
            self._bully(self.lower, f"P{sender} claims leadership")
        else:
            self._install_leader(message)
            self._finish_round()

    def _on_election(self, message):
        sender = message.sender_id
        if sender > self.node_id:
            self.trace.emit(
                self.node_id, "INVALID", f"ELECTION from higher ID P{sender}"
            )
            return
        self._send(
            sender, Message("OK", self.node_id, message.origin_id, message.election_id)
        )
        self._bully((sender,), f"Take over from P{sender}")

    def _bully(self, destinations, reason):
        """Leader nhac lai ket qua; node khac tu mo vong bau cua minh."""
        if self.leader_id == self.node_id:
            self._announce(destinations)
        else:
            self._start_election(reason)

    def _on_ok(self, message):
        if message.election_id != self.own_round:
            self.trace.emit(
                self.node_id,
                "IGNORED",
                "OK does not match the current round",
                election_id=message.election_id,
            )
            return
        if self.rounds[self.own_round] == WAITING_OK:
            self.rounds[self.own_round] = WAITING_COORDINATOR
            self.own_deadline = time.monotonic() + self.config.election_timeout
            self.trace.emit(
                self.node_id,
                "STEP_BACK",
                f"P{message.sender_id} is alive; wait for COORDINATOR",
                election_id=self.own_round,
            )

    def _tick(self, now):
        if (
            self.own_round
            and self.rounds[self.own_round] == WAITING_OK
            and now >= self.own_deadline
        ):
            waited = ", ".join(f"P{peer}" for peer in self.higher)
            self._declare_victory(f"Timeout waiting for OK from {waited}")
        # Lop cha xu ly heartbeat, timeout phat hien loi va COORDINATOR den qua han.
        super()._tick(now)
