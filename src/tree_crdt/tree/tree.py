from .node import Node

class Tree: 
    def __init__(self):
        self.tree = {}
        Node.__repr__ = Node.__str__
        # form:
        # {
        #    child_id: Node
        # }

    def move(self, node: Node): # actually adding edge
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
    
    def delete_node(self, node_id):
        self.tree[node_id] = None

    # def __call__(self):
    #     # Returns the current state of the tree as a set of (p, m, c) triples.
    #     state = set()
    #     for node in self.tree.values():
    #         if node is not None:
    #             # Convert metadata dict to a frozenset of items to make it hashable
    #             # This allows it to be stored in the set returned to the grader
    #             m_hashable = tuple(sorted(node.metadata.items()))
    #             state.add((node.parent, m_hashable, node.child))
    #     return state

    def __call__(self):
        # [span_2](start_span)Returns the current state of the tree according to the set representation[span_2](end_span)
        state = set()
        for node in self.tree.values():
            if node is not None:
                state.add(node)
        return state


    def __getitem__(self, key):
        # [span_1](start_span)Given the ID of a node, returns the associated Node object or None[span_1](end_span).
        return self.tree.get(key, None)

    def __str__(self):
        # [span_1](start_span)The PDF requires a string representation of the tree state[span_1](end_span)
        # Using pprint.pformat in main.py will call the __repr__ or __str__ of the 
        # [span_2](start_span)set elements, which are your Node objects[span_2](end_span).
        return str(self())
