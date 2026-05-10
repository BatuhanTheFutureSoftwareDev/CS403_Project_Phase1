from .node import Node


class Tree:
    def __init__(self):
        self.tree = {}
        Node.__repr__ = Node.__str__

    def move(self, node: Node):
        existing = self.tree.get(node.child)

        # Duplicate (p, m, c) already in tree — no-op.
        if existing is not None and existing == node:
            return

        # Cycle check: walk up from new parent. `seen` includes the child
        # itself, so a chain reaching it is a cycle; it also defends against
        # any pre-existing dict-level cycle.
        if node.parent is not None:
            seen = {node.child}
            curr = node.parent
            while curr is not None:
                if curr in seen:
                    return
                seen.add(curr)
                ancestor = self.tree.get(curr)
                if ancestor is None:
                    break
                curr = ancestor.parent

        self.tree[node.child] = node

    def __call__(self):
        return set(self.tree.values())

    def __getitem__(self, key):
        return self.tree.get(key, None)

    def __iter__(self):
        return iter(self.tree)

    def __contains__(self, key):
        return key in self.tree

    def __str__(self):
        return str(self())