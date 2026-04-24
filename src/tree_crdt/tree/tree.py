from .node import Node


class Tree:
  def __init__(self, nodes=None):
    self.__nodes = {}

    if nodes is not None:
      for node in nodes:
        self.move(node)

  def __call__(self):
    return set(self.__nodes.values())

  def __getitem__(self, child):
    return self.__nodes.get(child)

  def __contains__(self, item):
    if isinstance(item, Node):
      return self.__nodes.get(item.child) == item

    return item in self.__nodes

  def __len__(self):
    return len(self.__nodes)

  def __str__(self):
    return str(self())

  def _creates_cycle(self, child, parent):
    current = parent

    while current is not None:
      if current == child:
        return True

      current_node = self.__nodes.get(current)
      if current_node is None:
        return False

      current = current_node.parent

    return False

  def move(self, node):
    if self._creates_cycle(node.child, node.parent):
      return None

    self.__nodes[node.child] = node
    return None
