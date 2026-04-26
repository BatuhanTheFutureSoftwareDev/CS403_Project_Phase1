# NOTE: You can add new imports if you need
import json
import multiprocessing
import os
import pprint
import re
import threading
import time
import uuid
import zmq

from dotenv import load_dotenv

from tree_crdt import Replica
from tree_crdt.payload import MovePayload

# -----------------------------------------

# Helper functions:
def validate_ip(ip):
  pattern = r'^(([0-9]|[1-9][0-9]|1[0-9]{2}|2[0-4][0-9]|25[0-5])\.){3}([0-9]|[1-9][0-9]|1[0-9]{2}|2[0-4][0-9]|25[0-5])$'
  return re.match(pattern, ip) is not None

def parse_hosts(host_str):
  return [host for host in host_str.split(",") if validate_ip(host)]

# -----------------------------------------

# Configuration generators:

def generate_hierarchical_move(counter):
  """Config 1: Hierarchical tree (Root -> Children -> Grandchildren)"""
  if counter == 0:
    parent_id = None
    child_id = 0
    tree_type = "root"
  elif counter <= 3:
    parent_id = 0
    child_id = counter
    tree_type = "child"
  else:
    parent_id = ((counter - 4) % 3) + 1
    child_id = counter + 10
    tree_type = "grandchild"
  
  return parent_id, child_id, tree_type

def generate_wide_tree_move(counter):
  """Config 2: Wide tree with many siblings (one root with many children)"""
  parent_id = None if counter == 0 else 0
  child_id = counter
  tree_type = "root" if counter == 0 else "wide_child"
  
  return parent_id, child_id, tree_type

def generate_deep_chain_move(counter):
  """Config 3: Deep chain - linear parent-child relationships"""
  parent_id = counter - 1 if counter > 0 else None
  child_id = counter
  tree_type = "chain_node"
  
  return parent_id, child_id, tree_type

def get_move_generator(config_name):
  """Get the appropriate move generator function based on configuration name"""
  generators = {
    "hierarchical": generate_hierarchical_move,
    "wide": generate_wide_tree_move,
    "chain": generate_deep_chain_move
  }
  return generators.get(config_name, generate_hierarchical_move)  # Default to hierarchical

# -----------------------------------------

# TODO: Create the function for the listener thread of the replica here
# Signature:
# (
#  replica_obj, # The Replica object
#  zmq_context, # The ZeroMQ context for the sockets
#  shutdown_event, # The system shutdown event for the replica
#  replica_info, # Replica info: (host, main_base, listener_base)
#  num_replicas, # Number of replicas in the system
#  hosts, # The list of hosts in the system
#  all_replicas_done_event # The event that all replicas have reached the maximum timestamp
# )
# The function should not return any value
# See the PDF for a detailed description of the function

def listener_thread_func(
    replica_obj, 
    zmq_context, 
    shutdown_event, 
    replica_info, 
    num_replicas, 
    hosts, 
    all_replicas_done_event
):
    host, main_base, listener_base = replica_info
    
    # Create and setup MOVE-SUB socket
    move_sub = zmq_context.socket(zmq.SUB)
    move_sub.setsockopt_string(zmq.SUBSCRIBE, "MOVE")
    move_sub.setsockopt_string(zmq.SUBSCRIBE, "DONE")
    
    # Connect MOVE-SUB to the main thread addresses of OTHER replicas
    for i in range(num_replicas):
        if i != replica_obj.id:
            addr = f"tcp://{hosts[i]}:{main_base + i}"
            move_sub.connect(addr)
            
    # Create and setup ACK-PUB socket
    ack_pub = zmq_context.socket(zmq.PUB)
    ack_pub.bind(replica_obj.listener_addr)
    
    # Poller for non-blocking receive
    poller = zmq.Poller()
    poller.register(move_sub, zmq.POLLIN)
    
    done_received_from = set()
    
    # Poll while the replica is not shutting down
    while not shutdown_event.is_set():
        socks = dict(poller.poll(100)) # 100ms timeout to allow checking shutdown_event
        
        if move_sub in socks:
            topic_bytes, msg_bytes = move_sub.recv_multipart()
            topic = topic_bytes.decode('utf-8')
            msg = json.loads(msg_bytes.decode('utf-8'))
            
            if topic == "MOVE":
                if msg['sender_id'] != replica_obj.id:
                    # Create payload and apply
                    payload = MovePayload(
                        msg['sender_id'], 
                        msg['timestamp'], 
                        msg['parent'], 
                        msg['metadata'], 
                        msg['child']
                    )
                    replica_obj.apply_remote_move(payload)
                    
            elif topic == "DONE":
                sender_id = msg['sender_id']
                if sender_id != replica_obj.id:
                    # Update Lamport clock with received timestamp
                    replica_obj.tick_clock(msg['timestamp'])
                    
                    # Prepare and send ACK message
                    ack_msg = {
                        'sender_id': replica_obj.id,
                        'timestamp': replica_obj.current_timestamp(),
                        'ack_to': sender_id,
                        'ack_timestamp': msg['timestamp']
                    }
                    ack_pub.send_multipart([b"ACK", json.dumps(ack_msg).encode('utf-8')])
                    
                    # Track DONE messages
                    done_received_from.add(sender_id)
                    if len(done_received_from) == num_replicas - 1:
                        all_replicas_done_event.set()


def run_replica(
  run_id, 
  tree_config, 
  replica_id, 
  replica_info, 
  num_replicas, 
  hosts, 
  max_timestamp 
) -> None:
  host, main_base, listener_base = replica_info
  
  # Create the Replica object
  replica = Replica(replica_id, host, main_base, listener_base)

  # Events for orchestration
  shutdown_event = threading.Event()
  all_replicas_done_event = threading.Event()

  # Create the ZeroMQ context for the sockets
  zmq_context = zmq.Context()
  
  # Create and setup the ZeroMQ socket for publishing to "MOVE" and "DONE"
  move_pub = zmq_context.socket(zmq.PUB)
  move_pub.bind(replica.main_addr)

  time.sleep(1)

  # Create and setup the ZeroMQ socket for getting subscribed to "ACK"
  ack_sub = zmq_context.socket(zmq.SUB)
  ack_sub.setsockopt_string(zmq.SUBSCRIBE, "ACK")
  
  # Connect ACK-SUB to listener thread addresses of OTHER replicas
  for i in range(num_replicas):
      if i != replica_id:
          addr = f"tcp://{hosts[i]}:{listener_base + i}"
          ack_sub.connect(addr)

  # Create the listener thread and start it
  listener_t = threading.Thread(
      target=listener_thread_func,
      args=(replica, zmq_context, shutdown_event, replica_info, num_replicas, hosts, all_replicas_done_event)
  )
  listener_t.start()

  time.sleep(3)

  counter: int = 0
  move_generator = get_move_generator(tree_config)

  # Generate moves until the maximum timestamp is reached
  # while replica.current_timestamp() < max_timestamp:
  #     parent_id, child_id, tree_type = move_generator(counter)

  #     metadata = {
  #       "count": counter,
  #       "config": tree_type,
  #       "replica": replica.id
  #     }
      
  #     # Apply locally
  #     payload = replica.apply_local_move(parent_id, metadata, child_id)
      
  #     # Broadcast MOVE
  #     move_msg = {
  #         'sender_id': payload.id,
  #         'timestamp': payload.timestamp,
  #         'parent': payload.parent,
  #         'metadata': payload.metadata,
  #         'child': payload.child
  #     }
  #     move_pub.send_multipart([b"MOVE", json.dumps(move_msg).encode('utf-8')])
      
  #     counter += 1
  #     time.sleep(0.01) # Small delay to prevent overwhelming sockets

  while replica.current_timestamp() < max_timestamp:
    parent_id, child_id, tree_type = move_generator(counter)
    
    # 1. Get the NEXT timestamp first so it can be included in metadata
    # Alternatively, you can use replica.current_timestamp() + 1 if inc() is always +1
    target_timestamp = replica.current_timestamp() + 1

    metadata = {
      "count": counter,
      "timestamp": target_timestamp, # Add this to match the sample
      "config": tree_type,
      "replica": replica.id
    }
    
    # 2. Apply locally (This will increment the clock to target_timestamp)
    payload = replica.apply_local_move(parent_id, metadata, child_id)
    
    # 3. Broadcast MOVE
    move_msg = {
        'sender_id': payload.id,
        'timestamp': payload.timestamp,
        'parent': payload.parent,
        'metadata': payload.metadata,
        'child': payload.child
    }
    move_pub.send_multipart([b"MOVE", json.dumps(move_msg).encode('utf-8')])
    
    counter += 1
    time.sleep(0.01)


  # Poller for the ACK socket
  ack_poller = zmq.Poller()
  ack_poller.register(ack_sub, zmq.POLLIN)
  
  ack_received_from = set()

  if num_replicas > 1:
    while True:
      # Generate and broadcast the DONE message
      done_msg = {
          'sender_id': replica.id,
          'timestamp': replica.current_timestamp()
      }
      move_pub.send_multipart([b"DONE", json.dumps(done_msg).encode('utf-8')])

      # Poll the ACK socket periodically (e.g., every 300ms)
      socks = dict(ack_poller.poll(300))
      
      if ack_sub in socks:
          topic_bytes, msg_bytes = ack_sub.recv_multipart()
          msg = json.loads(msg_bytes.decode('utf-8'))
          
          # Check target and sender ID
          if msg['ack_to'] == replica.id and msg['sender_id'] != replica.id:
              ack_received_from.add(msg['sender_id'])

      # Terminate loop if ACKs received from everyone AND all other replicas are DONE
      if len(ack_received_from) == num_replicas - 1 and all_replicas_done_event.is_set():
          shutdown_event.set()
          break
  else:
      # Edge case for running a single replica (testing)
      shutdown_event.set()
  
  # Join the listener thread
  listener_t.join()

  # NOTE: You are not allowed to modify the with block below
  with open(f"runs/{run_id.hex}_replica_{replica.id}.txt", "w") as final_file:
    final_file.write(f"[TREE STATE]\nReplica {replica.id}, tree structure: {tree_config}, maximum timestamp: {max_timestamp}\n")
    final_file.write(pprint.pformat(replica.tree()))

# -----------------------------------------

def main(
  num_replicas,
  tree_config,
  hosts,
  main_base,
  listener_base,
  max_timestamp = None,
) -> None:
  run_id: uuid.UUID = uuid.uuid4()
 
  os.makedirs("runs", exist_ok = True)

  processes = []
  
  # Create and start the replica processes
  for i in range(num_replicas):
      # Only create processes for local hosts (127.0.0.1 or localhost)
      if hosts[i] in ["127.0.0.1", "localhost", "0.0.0.0"]:
          p = multiprocessing.Process(
              target=run_replica,
              args=(
                  run_id, 
                  tree_config, 
                  i, 
                  (hosts[i], main_base, listener_base), 
                  num_replicas, 
                  hosts, 
                  max_timestamp
              )
          )
          processes.append(p)
          p.start()

  # Join the replica processes
  for p in processes:
      p.join()

# -----------------------------------------

if __name__ == "__main__":
  load_dotenv()

  if os.getenv("HOSTS") is None:
    exit(os.EX_USAGE)

  hosts: list[str] = parse_hosts(str(os.getenv("HOSTS")))
  num_replicas: int = len(hosts)

  try:
    if os.getenv("MAIN_BASE") is None:
      exit(os.EX_USAGE)

    main_base: int = int(str(os.getenv("MAIN_BASE")))
  except ValueError as err:
    print(err)
    exit(os.EX_USAGE)

  try:
    if os.getenv("LISTENER_BASE") is None:
      exit(os.EX_USAGE)

    listener_base: int = int(str(os.getenv("LISTENER_BASE")))
  except ValueError as err:
    print(err)
    exit(os.EX_USAGE)

  try:
    if os.getenv("MAX_TIMESTAMP") is None:
      exit(os.EX_USAGE)

    max_timestamp: int = int(str(os.getenv("MAX_TIMESTAMP")))

    if max_timestamp < 0:
      print("MAX_TIMESTAMP must be a non-negative integer")
      exit(os.EX_USAGE)

  except ValueError as err:
    print(err)
    exit(os.EX_USAGE)

  try:
    if os.getenv("TREE_CONFIG") is None:
      exit(os.EX_USAGE)

    tree_config: str = str(os.getenv("TREE_CONFIG"))

    if (tree_config != "hierarchical") and (tree_config != "wide") and tree_config != "chain":
      print("TREE_CONFIG must be \"hierarchical\", \"wide\", or \"chain\"")
      exit(os.EX_USAGE)

  except ValueError as err:
    print(err)
    exit(os.EX_USAGE)
  
  main(num_replicas, tree_config, hosts, main_base, listener_base, max_timestamp)
