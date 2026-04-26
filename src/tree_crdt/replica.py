import threading
import copy
from .clock.lamport import LamportClock
from .tree.node import Node
from .payload import MovePayload
from .tree import Tree

class Replica:
    def __init__(self, id, host, main_base, listener_base):
        self._id = id
        self._tree = Tree()
        self._op_log = [] # Renamed from move_history to match PDF
        self._clock = LamportClock(self._id)
        self._zmq_main_addr = f'tcp://{host}:{main_base + id}'
        self._zmq_listener_addr = f'tcp://{host}:{listener_base + id}'
        self.lock = threading.RLock()

    @property
    def id(self):
        return self._id

    @property
    def clock(self):
        return copy.deepcopy(self._clock)

    @property
    def tree(self):
        return copy.deepcopy(self._tree)

    @property
    def log(self):
        return copy.deepcopy(self._op_log)

    @property
    def main_addr(self):
        return self._zmq_main_addr

    @property
    def listener_addr(self):
        return self._zmq_listener_addr

    def current_timestamp(self):
        return self._clock.timestamp

    def tick_clock(self, received):
        with self.lock:
            if received is None:
                self._clock.inc()
            else:
                self._clock.update(received)
            return self._clock.timestamp

    def apply_local_move(self, parent, metadata, child):
        with self.lock:
            self._clock.update(None)
            new_timestamp = self._clock.timestamp
            if isinstance(metadata, dict) and "timestamp" in metadata:
                metadata = {**metadata, "timestamp": new_timestamp}
            payload = MovePayload(self._id, new_timestamp, parent, metadata, child)
            self._apply_move(payload) # fine with RLock
            return payload
    
    def apply_remote_move(self, payload):
        with self.lock:
            self._clock.update(payload.timestamp)
            self._apply_move(payload)

    def _apply_move(self, move: MovePayload):
        with self.lock:
            if len(self._op_log) == 0:
                # Passing Node object instead of 3 parameters
                state, old_p = self._tree.move(Node(move.parent, move.metadata, move.child))
                if state != 0: 
                    self._op_log.append((move.id, move.timestamp, old_p, move.parent, move.metadata, move.child))

            elif move.timestamp > self._op_log[-1][1]:
                state, old_p = self._tree.move(Node(move.parent, move.metadata, move.child)) 
                if state != 0: 
                    self._op_log.append((move.id, move.timestamp, old_p, move.parent, move.metadata, move.child))

            elif move.timestamp == self._op_log[-1][1]:
                to_redo_list = []
                while (len(self._op_log) != 0 and move.id < self._op_log[-1][0] and move.timestamp == self._op_log[-1][1]): 
                    last_op = self._op_log.pop()
                    self.undo(last_op)
                    to_redo_list.append(last_op)

                state, old_p = self._tree.move(Node(move.parent, move.metadata, move.child)) 
                if state != 0: 
                    self._op_log.append((move.id, move.timestamp, old_p, move.parent, move.metadata, move.child))

                while (len(to_redo_list) != 0): 
                    to_redo = to_redo_list.pop()
                    state, old_p = self._tree.move(Node(to_redo[3], to_redo[4], to_redo[5])) 
                    if state != 0: 
                        self._op_log.append((to_redo[0], to_redo[1], old_p, to_redo[3], to_redo[4], to_redo[5]))

            else:
                to_redo_list = []
                while (len(self._op_log) != 0 and move.timestamp < self._op_log[-1][1]): 
                    last_op = self._op_log.pop()
                    self.undo(last_op)
                    to_redo_list.append(last_op)

                while (len(self._op_log) != 0 and move.id < self._op_log[-1][0] and move.timestamp == self._op_log[-1][1]): 
                    last_op = self._op_log.pop()
                    self.undo(last_op)
                    to_redo_list.append(last_op)

                state, old_p = self._tree.move(Node(move.parent, move.metadata, move.child)) 
                if state != 0: 
                    self._op_log.append((move.id, move.timestamp, old_p, move.parent, move.metadata, move.child))

                while (len(to_redo_list) != 0): 
                    to_redo = to_redo_list.pop()
                    state, old_p = self._tree.move(Node(to_redo[3], to_redo[4], to_redo[5]))  
                    if state != 0: 
                        self._op_log.append((to_redo[0], to_redo[1], old_p, to_redo[3], to_redo[4], to_redo[5]))

    def undo(self, op_log):
        child = op_log[5]
        i = len(self._op_log) - 1
        while (i >= 0):
            if self._op_log[i][5] == child:
                prev_p = self._op_log[i][3]
                prev_m = self._op_log[i][4]
                self._tree.tree[child] = Node(prev_p, prev_m, child) 
                return 
            
            i -= 1

        self._tree.delete_node(child) 

    def __str__(self):
        return f"ID: {self._id}, Timestamp: {self.current_timestamp()}"
