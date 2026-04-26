import threading

from .clock.lamport import LamportClock
from .tree.node import Node
from .payload import MovePayload
from .tree import Tree



class Replica:
    def __init__(self, id, zmq_main_addr, zmq_listener_addr):
        self._id = id
        self.tree = Tree
        self.move_history = []
        self.clock = LamportClock(self._id)
        self._zmq_main_addr = zmq_main_addr
        self._zmq_listener_addr = zmq_listener_addr
        self.lock = threading.Lock()

    def apply_local_move(self, parent, metadata, child):
        self.clock.inc()
        payload = MovePayload(self._id, self.clock.timestamp, parent, metadata, child)
        self.apply_move(payload)
        return payload # main broadcasts so other replicas also do the same changes
    
    def apply_remote_move(self, payload: MovePayload):
        self.clock.update(payload.timestamp)
        self.apply_move(payload)

    def apply_move(self, move: MovePayload):
        self.lock.acquire()
        if len(self.move_history) == 0:
            state, old_p = self.tree.add_node(move.parent, move.metadata, move.child)
            if state == 0: # duplicate message --> discard
                pass
            else: # a fail or a success
                self.move_history.append((move.id, move.timestamp, old_p, move.parent, move.metadata ,move.child))

        elif move.timestamp > self.move_history[-1][1]:
            state, old_p = self.tree.add_node(move.parent, move.metadata, move.child) # should return the old p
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

            state, old_p = self.tree.add_node(move.parent, move.metadata, move.child) # do
            if state == 0: # duplicate message --> discard
                pass
            else: # a fail or a success
                self.move_history.append((move.id, move.timestamp, old_p, move.parent, move.metadata ,move.child))

            while (len(to_redo_list) != 0): # redo
                to_redo = to_redo_list.pop()
                state, old_p = self.tree.add_node(to_redo[3], to_redo[4], to_redo[5]) # the relevant part of to_redo for the function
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

            state, old_p = self.tree.add_node(move.parent, move.metadata, move.child) # do
            if state == 0: # duplicate message --> discard
                pass
            else: # a fail or a success
                self.move_history.append((to_redo[0], to_redo[1], old_p, to_redo[3], to_redo[4], to_redo[5]))

            while (len(to_redo_list) != 0): # redo
                to_redo = to_redo_list.pop()
                state, old_p = self.tree.add_node(to_redo[3], to_redo[4], to_redo[5])  # the relevant part of to_redo for the function
                if state == 0: # duplicate message --> discard
                    pass
                else: # a fail or a success
                    self.move_history.append((move.id, move.timestamp, old_p, move.parent, move.metadata ,move.child))

            self.lock.release()

    def undo(self):
        pass

    def do(self):
        pass

    def redo(self):
        pass