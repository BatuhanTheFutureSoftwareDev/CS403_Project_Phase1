# NOTE: You can add new imports if you need
import json
import multiprocessing
import os
import pprint
import random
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

def generate_random_move_delete(replica, counter):
  """Generates random moves and deletes based on the current tree state"""
  tree = replica.tree
  current_nodes = [node_id for node_id in tree if node_id >= 0]
  
  if not current_nodes or (counter < 2) or (random.random() < 0.1):
    child_id = (replica.id * 1000) + counter + 50
    return None, child_id, "random_root"
  
  if random.random() < 0.2:
    child_to_delete = random.choice(current_nodes)
    return None, child_to_delete, "random_delete"
  
  child_id = random.choice(current_nodes)
  potential_parents = [None] + current_nodes
  parent_id = random.choice(potential_parents)
  
  return parent_id, child_id, "random_move"

def get_move_generator(config_name):
  """Get the appropriate move generator function based on configuration name"""
  generators = {
    "hierarchical": generate_hierarchical_move,
    "wide": generate_wide_tree_move,
    "chain": generate_deep_chain_move
  }
  return generators.get(config_name, generate_hierarchical_move)

# -----------------------------------------

def listener_thread_func(
  replica_obj,
  zmq_context,
  shutdown_event,
  replica_info,
  num_replicas,
  hosts,
  all_replicas_done_event
):
  print(f"[Replica {replica_obj.id}] Listener thread starting...")
  
  move_sub = zmq_context.socket(zmq.SUB)
  _, main_base, _ = replica_info
  for i, host in enumerate(hosts):
    if i == replica_obj.id:
      continue
    addr = f"tcp://{host}:{main_base + i}"
    move_sub.connect(addr)
  
  # Forward compatibility precaution: Subscribe to all topics so we can gracefully discard unknown ones
  move_sub.setsockopt_string(zmq.SUBSCRIBE, "")

  done_rep = zmq_context.socket(zmq.REP)
  done_rep.bind(replica_obj.listener_addr)

  poller = zmq.Poller()
  poller.register(move_sub, zmq.POLLIN)
  poller.register(done_rep, zmq.POLLIN)

  done_replicas = set()

  while not shutdown_event.is_set():
    socks = dict(poller.poll(timeout=100))
    
    if move_sub in socks and socks[move_sub] == zmq.POLLIN:
      try:
        topic = move_sub.recv_string()
        if topic == "MOVE":
          data = move_sub.recv_json()
          sender_id = data["sender_id"]
          
          if "timestamp" in data:
            data["timestamp"] = {int(k): v for k, v in data["timestamp"].items()}
          
          if "peer_progress" in data:
            data["peer_progress"] = {int(k): v for k, v in data["peer_progress"].items()}
            replica_obj.record_last_timestamp(sender_id, data["peer_progress"])
          
          # Only apply actual moves (not heartbeats)
          if data["child"] != -1:
            # Pass any extra fields kwargs for forward compatibility
            op = MovePayload(sender_id, data["timestamp"], data["parent"], data["metadata"], data["child"], **{k:v for k,v in data.items() if k not in ["sender_id", "timestamp", "parent", "metadata", "child", "peer_progress"]})
            replica_obj.apply_remote_move(op)
          else:
            # For heartbeats, just update the clock
            replica_obj.tick_clock(data["timestamp"])
        else:
          # Forward compatibility: gracefully discard unknown topics introduced in Phase 3
          # We must consume the remaining parts of the multipart message
          if move_sub.getsockopt(zmq.RCVMORE):
            move_sub.recv_json()
            
      except Exception as e:
        print(f"[Replica {replica_obj.id}] Listener MOVE error: {e}")

    if done_rep in socks and socks[done_rep] == zmq.POLLIN:
      try:
        done_msg = done_rep.recv_json()
        sender_id = done_msg["sender_id"]
        if "timestamp" in done_msg:
          done_msg["timestamp"] = {int(k): v for k, v in done_msg["timestamp"].items()}
        replica_obj.tick_clock(done_msg["timestamp"])
        replica_obj.record_last_timestamp(sender_id, done_msg["timestamp"])
        done_replicas.add(sender_id)
        done_rep.send_string("ACK")
        if len(done_replicas) == num_replicas - 1:
          all_replicas_done_event.set()
      except Exception as e:
        print(f"[Replica {replica_obj.id}] Listener DONE error: {e}")

  move_sub.close()
  done_rep.close()

def run_replica(
  run_id,
  tree_config,
  replica_id,
  replica_info,
  num_replicas,
  hosts,
  max_timestamp,
) -> None:
  host, main_base, listener_base = replica_info
  replica = Replica(replica_id, host, main_base, listener_base, num_replicas)
  context = zmq.Context()
  
  move_pub = context.socket(zmq.PUB)
  move_pub.bind(replica.main_addr)
  
  time.sleep(1)

  done_req_sockets = {}
  if num_replicas > 1:
    for i in range(num_replicas):
      if i == replica_id:
        continue
      sock = context.socket(zmq.REQ)
      sock.connect(f"tcp://{hosts[i]}:{listener_base + i}")
      sock.RCVTIMEO = 2000
      done_req_sockets[i] = sock

  shutdown_event = threading.Event()
  all_replicas_done_event = threading.Event()
  
  listener_thread = threading.Thread(
    target=listener_thread_func,
    args=(replica, context, shutdown_event, replica_info, num_replicas, hosts, all_replicas_done_event)
  )
  listener_thread.start()

  time.sleep(2)

  counter = 0
  move_generator = get_move_generator(tree_config)

  while True:
    is_at_max = False
    is_phase2 = False
    if max_timestamp is not None:
      is_at_max = (counter >= 2 * max_timestamp)
      is_phase2 = (counter >= max_timestamp)

    if is_at_max:
      break
    
    if is_phase2 and max_timestamp is not None:
      others_ready = True
      local_vclock = replica.current_timestamp()
      for other_id in range(num_replicas):
        if other_id == replica_id: continue
        peer_ts = replica.get_peer_timestamp(other_id)
        last_val = max(peer_ts.get(other_id, 0), local_vclock.get(other_id, 0))
        if last_val < max_timestamp:
          others_ready = False
          if counter % 10 == 0:
            print(f"[Replica {replica_id}] Waiting for {other_id} (val={last_val} < {max_timestamp}). My vclock: {local_vclock}, Peer progress: {peer_ts}")
          break
      
      if not others_ready:
        # Broadcast current status to wake up others
        move_pub.send_string("MOVE", flags=zmq.SNDMORE)
        move_pub.send_json({
          "sender_id": replica_id,
          "timestamp": replica.current_timestamp(),
          "parent": None,
          "metadata": {"status": "active", "type": "heartbeat"},
          "child": -1,
          "peer_progress": replica.current_timestamp()
        })
        time.sleep(0.5)
        continue

    if is_phase2:
      parent_id, child_id, tree_type = generate_random_move_delete(replica, counter)
    else:
      parent_id, child_id, tree_type = move_generator(counter)
    
    status = "deleted" if tree_type == "random_delete" else "active"
    metadata = {"count": counter, "config": tree_type, "replica": replica_id, "status": status, "peer_progress": replica.current_timestamp()}
    
    move_payload = replica.apply_local_move(parent_id, metadata, child_id)
    
    move_pub.send_string("MOVE", flags=zmq.SNDMORE)
    move_pub.send_json({
      "sender_id": replica_id,
      "timestamp": move_payload.timestamp,
      "parent": move_payload.parent,
      "metadata": move_payload.metadata,
      "child": move_payload.child,
      "peer_progress": replica.current_timestamp()
    })
    
    if counter % 5 == 0:
      print(f"[Replica {replica_id}] Applied move {counter}, vclock: {replica.current_timestamp()}")
    
    counter += 1
    time.sleep(0.05)

  # Termination
  print(f"[Replica {replica_id}] Entering termination...")
  done_msg = {"sender_id": replica_id, "timestamp": replica.current_timestamp()}
  if num_replicas > 1:
    received_acks = set()
    failed_to_send_acks = set()
    
    while True:
      for peer_id, sock in done_req_sockets.items():
        if peer_id in received_acks: continue
        try:
          sock.send_json(done_msg)
          if sock.recv_string() == "ACK":
            print(f"[Replica {replica_id}] Received ACK from {peer_id}")
            received_acks.add(peer_id)
            if peer_id in failed_to_send_acks:
              failed_to_send_acks.remove(peer_id)
        except zmq.Again:
          print(f"[Replica {replica_id}] Timeout sending DONE to {peer_id}")
          failed_to_send_acks.add(peer_id)
          sock.close()
          done_req_sockets[peer_id] = context.socket(zmq.REQ)
          done_req_sockets[peer_id].connect(f"tcp://{hosts[peer_id]}:{listener_base + peer_id}")
          done_req_sockets[peer_id].RCVTIMEO = 2000
          
      all_done = all_replicas_done_event.is_set()
      accounted = len(received_acks | failed_to_send_acks | {replica_id})
      print(f"[Replica {replica_id}] Termination wait: acks={received_acks}, failed={failed_to_send_acks}, all_done={all_done}, accounted={accounted}")
      if all_done and accounted == num_replicas:
        break
      time.sleep(1)

  shutdown_event.set()
  listener_thread.join()
  move_pub.close()
  for sock in done_req_sockets.values(): sock.close()
  context.term()

  os.makedirs("runs", exist_ok=True)
  with open(f"runs/{run_id.hex}_replica_{replica.id}.txt", "w") as f:
    f.write(f"[TREE STATE]\nReplica {replica.id}, tree structure: {tree_config}, maximum timestamp: {max_timestamp}\n")
    f.write(pprint.pformat(replica.tree(deleted = True)))

def main(num_replicas, tree_config, hosts, main_base, listener_base, max_timestamp = None) -> None:
  run_id = uuid.uuid4()
  processes = []
  for i in range(num_replicas):
    if hosts[i] == "127.0.0.1":
      p = multiprocessing.Process(target=run_replica, args=(run_id, tree_config, i, (hosts[i], main_base, listener_base), num_replicas, hosts, max_timestamp))
      p.start()
      processes.append(p)
  
  for p in processes: p.join()

if __name__ == "__main__":
  load_dotenv()
  hosts = parse_hosts(str(os.getenv("HOSTS", "127.0.0.1,127.0.0.1,127.0.0.1")))
  num_replicas = len(hosts)
  main_base = int(os.getenv("MAIN_BASE", "5000"))
  listener_base = int(os.getenv("LISTENER_BASE", "6000"))
  max_timestamp = int(os.getenv("MAX_TIMESTAMP", "5"))
  tree_config = os.getenv("TREE_CONFIG", "hierarchical")
  main(num_replicas, tree_config, hosts, main_base, listener_base, max_timestamp)
