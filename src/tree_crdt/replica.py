import copy
import threading

from .clock.lamport import LamportClock
from .payload import MovePayload
from .tree import Tree
from .tree.node import Node


class Replica:
    def __init__(self, id, host, main_base, listener_base, num_replicas=None):
        self._id = id
        self._tree = Tree()
        # Only successful moves are recorded.
        self._op_log = []
        self._clock = LamportClock(id=id)
        self._zmq_main_addr = f'tcp://{host}:{main_base + id}'
        self._zmq_listener_addr = f'tcp://{host}:{listener_base + id}'
        self._lock = threading.RLock()

    # ---- properties --------------------------------------------------

    @property
    def id(self):
        return self._id

    @property
    def clock(self):
        with self._lock:
            return copy.deepcopy(self._clock)

    @property
    def tree(self):
        with self._lock:
            return copy.deepcopy(self._tree)

    @property
    def log(self):
        with self._lock:
            return copy.deepcopy(self._op_log)

    @property
    def main_addr(self):
        return self._zmq_main_addr

    @property
    def listener_addr(self):
        return self._zmq_listener_addr

    # ---- clock -------------------------------------------------------

    def current_timestamp(self):
        return self._clock.timestamp

    def tick_clock(self, received):
        with self._lock:
            self._clock.update(received)
            return self._clock.timestamp

    # ---- move application -------------------------------------------

    def apply_local_move(self, parent, metadata, child):
        with self._lock:
            self._clock.update(None)
            t = self._clock.timestamp
            if isinstance(metadata, dict) and "timestamp" in metadata:
                metadata = {**metadata, "timestamp": t}
            payload = MovePayload(self._id, t, parent, metadata, child)
            self._apply_move(payload)
            return payload

    def apply_remote_move(self, op):
        with self._lock:
            self._clock.update(op.timestamp)
            self._apply_move(op)

    def _apply_move(self, op):
        with self._lock:
            # 1. Roll back every entry whose (t, id) is strictly greater.
            to_redo = []
            while self._op_log and self._is_successor(self._op_log[-1], op):
                entry = self._op_log.pop()
                self._undo(entry)
                to_redo.append(entry)

            # 2. Do this op.
            self._do(op.id, op.timestamp, op.parent, op.metadata, op.child)

            # 3. Redo rolled-back entries, smallest (t, id) first.
            while to_redo:
                e_id, e_t, _, p, m, c = to_redo.pop()
                self._do(e_id, e_t, p, m, c)

    # ---- helpers -----------------------------------------------------

    def _do(self, op_id, t, p, m, c):
        """Apply (p, m, c) to the tree; log only if state actually changed."""
        new_node = Node(p, m, c)
        existing = self._tree.tree.get(c)
        old_p = existing.parent if existing is not None else None

        self._tree.move(new_node)

        after = self._tree.tree.get(c)
        if after is not None and after == new_node and existing != new_node:
            self._op_log.append((op_id, t, old_p, p, m, c))

    @staticmethod
    def _is_successor(entry, op):
        """True iff entry's (t, id) > op's (t, id) lexicographically."""
        e_id, e_t = entry[0], entry[1]
        return (e_t, e_id) > (op.timestamp, op.id)

    def _undo(self, entry):
        """Revert the tree change made by `entry`."""
        c = entry[5]
        # Most recent applied op on c determines the prior state.
        for prev in reversed(self._op_log):
            if prev[5] == c:
                _, _, _, p, m, _ = prev
                self._tree.tree[c] = Node(p, m, c)
                return
        # No prior op on c — it was a creation. Remove.
        self._tree.tree.pop(c, None)

    def __str__(self):
        return f"ID: {self._id}, Timestamp: {self.current_timestamp()}"