import threading

from .clock.lamport import LamportClock
from .tree.node import Node
from .payload import MovePayload
from .tree import Tree

class Replica:
    def __init__(self):
        self.tree = Tree

    def apply_move(move):
        pass