from .node import Node

class Tree: 
    # there is a 1-1 relationships between children and Node's !!!!

    def __init__(self):
      self.tree = {}
      # form:
      # {
      #    child_id: Node
      # }

    def add_node(self, node: Node):
        # 0: Discard 
        # 1: Fail
        # 2: Success

        # I am not so sure about returning old_p no matter what

        existing_node = self.tree.get(node.child)
        old_p = existing_node.parent if existing_node is not None else None

        if self.tree.get(node.child) == node:
            return 0, old_p # duplicate message 

        if node.parent is None:
            if node.child != 0: # only node 0 can be the root
                return 1, old_p
        else:
            curr_p_id = node.parent
            while curr_p_id is not None:
                if curr_p_id == node.child:
                    return 1, old_p # cycle detected
                
                parent_node = self.tree.get(curr_p_id)
                if parent_node is None:
                    return 1, old_p # parent doesn't exist
                
                curr_p_id = parent_node.parent

        # get the old_p before overwriting the node in the dictionary
        existing_node = self.tree.get(node.child)
        old_p = existing_node.parent if existing_node is not None else None

        # apply the move
        self.tree[node.child] = node
        
        return 2, old_p # return success code and the old_p
