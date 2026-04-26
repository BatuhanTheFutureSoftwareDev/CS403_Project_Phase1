import threading
import copy

from .clock.lamport import LamportClock
from .tree.node import Node
from .payload import MovePayload
from .tree import Tree

class Replica:
    def __init__(self, id, host, main_base, listener_base):
        self._id = id
        self.tree = Tree()
        self.move_history = []
        self.clock = LamportClock(self._id)
        self._zmq_main_addr = f'tcp://{host}:{main_base + id}'
        self._zmq_listener_addr = f'tcp://{host}:{listener_base + id}'
        self.lock = threading.Lock()

    def tick_clock(self, received):
        with self.lock:
            if received is None:
                self.clock.inc() 
            else:
                self.clock.update(received) 
            return self.clock.timestamp

    def apply_local_move(self, parent, metadata, child):
        new_timestamp = self.tick_clock(None)
        payload = MovePayload(self._id, new_timestamp, parent, metadata, child)
        self._apply_move(payload)
        return payload 
    
    def apply_remote_move(self, payload: MovePayload):
        self.tick_clock(payload.timestamp)
        self._apply_move(payload)

    def _apply_move(self, move: MovePayload):
        with self.lock:
            if len(self.move_history) == 0:
                state, old_p = self.tree.move(move.parent, move.metadata, move.child)
                if state == 0: # duplicate message --> discard
                    pass
                else: # a fail or a success
                    self.move_history.append((move.id, move.timestamp, old_p, move.parent, move.metadata ,move.child))

            elif move.timestamp > self.move_history[-1][1]:
                state, old_p = self.tree.move(move.parent, move.metadata, move.child) # should return the old p
                if state == 0: # duplicate message --> discard
                    pass
                else: # a fail or a success
                    self.move_history.append((move.id, move.timestamp, old_p, move.parent, move.metadata ,move.child))

            elif move.timestamp == self.move_history[-1][1]:
                to_redo_list = []
                while (len(self.move_history) != 0 and move.id < self.move_history[-1][0] and move.timestamp == self.move_history[-1][1]): # undo
                    last_op = self.move_history.pop()
                    self.undo(last_op)
                    to_redo_list.append(last_op)

                state, old_p = self.tree.move(move.parent, move.metadata, move.child) # do
                if state == 0: # duplicate message --> discard
                    pass
                else: # a fail or a success
                    self.move_history.append((move.id, move.timestamp, old_p, move.parent, move.metadata ,move.child))

                while (len(to_redo_list) != 0): # redo
                    to_redo = to_redo_list.pop()
                    state, old_p = self.tree.move(to_redo[3], to_redo[4], to_redo[5]) # the relevant part of to_redo for the function
                    if state == 0: # duplicate message --> discard
                        pass
                    else: # a fail or a success
                        self.move_history.append((to_redo[0], to_redo[1], old_p, to_redo[3], to_redo[4], to_redo[5]))

            else:
                to_redo_list = []
                while (len(self.move_history) != 0 and move.timestamp < self.move_history[-1][1]): # undo
                    last_op = self.move_history.pop()
                    self.undo(last_op)
                    to_redo_list.append(last_op)

                while (len(self.move_history) != 0 and move.id < self.move_history[-1][0] and move.timestamp == self.move_history[-1][1]): # still undo
                    last_op = self.move_history.pop()
                    self.undo(last_op)
                    to_redo_list.append(last_op)

                state, old_p = self.tree.move(move.parent, move.metadata, move.child) # do
                if state == 0: # duplicate message --> discard
                    pass
                else: # a fail or a success
                    self.move_history.append((move.id, move.timestamp, old_p, move.parent, move.metadata ,move.child))

                while (len(to_redo_list) != 0): # redo
                    to_redo = to_redo_list.pop()
                    state, old_p = self.tree.move(to_redo[3], to_redo[4], to_redo[5])  # the relevant part of to_redo for the function
                    if state == 0: # duplicate message --> discard
                        pass
                    else: # a fail or a success
                        self.move_history.append((to_redo[0], to_redo[1], old_p, to_redo[3], to_redo[4], to_redo[5]))
                    

    def undo(self, op_log):
        child = op_log[5]
        i = len(self.move_history) - 1
        while (i >= 0):
            if self.move_history[i][5] == child:
                prev_p = self.move_history[i][3]
                prev_m = self.move_history[i][4]
                
                self.tree.tree[child] = Node(prev_p, prev_m, child) # force this change in spite of temporary cycles 
                return 
            
            i -= 1

        self.tree.delete_node(child) 

    @property
    def id(self):
        return self._id

    @property
    def clock(self):
        return copy.deepcopy(self.clock)

    @property
    def tree(self):
        return copy.deepcopy(self.tree)

    @property
    def log(self):
        return copy.deepcopy(self.move_history)

    @property
    def main_addr(self):
        return self._zmq_main_addr

    @property
    def listener_addr(self):
        return self._zmq_listener_addr

    def current_timestamp(self):
        return self.clock.timestamp

    def tick_clock(self, received):
        with self.lock:
            if received is None:
                self.clock.inc() # Handles local move tick
            else:
                self.clock.update(received) # Handles remote move tick
            return self.clock.timestamp

    def __str__(self):
        return f"ID: {self._id}, Timestamp: {self.current_timestamp()}"
