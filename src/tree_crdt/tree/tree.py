from .node import Node

class Tree: 
    # there is a 1-1 relationships between childs and Node's !!!!



    def __init__(self):
      self.tree = {}
      # form:
      # {
      #    child_id: Node
      # }

    def add_node(self, node: Node):
      # if node.child in self.tree:
      #   if self.tree.get(node.child) == node:
      #     return
      #   else:
      #       temp = node
      #       while temp.parent != None: # verification logic, currently not working correctly
      #           temp = self.tree[temp.parent]
      #           if temp.parent == node.child:
      #               return
      #       self.tree[node.child] = node
      # else:
         
        
      if self.tree.get(node.child) == node:
          return # duplicate message, 

      if node.parent is None:
          if node.child != 0: # only node 0 can be the parent
              return 
      else:
          curr_p_id = node.parent
          while curr_p_id is not None:
              if curr_p_id == node.child:
                  return # cycle detected
              
              parent_node = self.tree.get(curr_p_id)
              if parent_node is None:
                  return # parent doesn't exist
              
              curr_p_id = parent_node.parent

      self.tree[node.child] = node
