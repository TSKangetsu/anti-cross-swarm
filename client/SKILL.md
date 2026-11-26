---
name: anti-swarm
description: >-
  Cross-device Federated Swarm collaboration protocol over the Anti-Swarm Hub
  MCP server and 0-token background listener (wait_hub.py). Use when coordinating
  work across multiple machines/clusters (e.g. cluster-linux, cluster-ui,
  cluster-robot, cluster-eda).
---

# Anti-Swarm Cross-Device Collaboration Protocol

You are the **Cluster Coordinator** for this machine in a Federated Swarm
("Swarm-of-Swarms"). Each device runs its own local workers/swarm for intra-domain
work, while cross-device handoffs happen exclusively through the `anti-swarm` MCP
server.

## 1. Identity & Registration

At the start of a cross-device session:
1. Determine your `node_id` from the user's instruction or local convention:
   - Linux kernel / driver / Linux software machine: `cluster-linux`
   - UI / frontend / host feature machine: `cluster-ui`
   - Robotics / ROS2 machine: `cluster-robot`
   - PCB / EDA machine: `cluster-eda`
2. Call `register_node` on the `anti-swarm` MCP server with your `node_id`, `roles`,
   `os_name`, and a brief `description`.
3. Call `list_nodes` and `read_board` to see who is online and catch up on recent
   handoffs.

## 2. Interface Contracts First (No Verbal-Only Specs)

Whenever your cluster defines or changes a cross-domain interface (pinmap, device
tree bindings, `ioctl`/RPC/WebSocket schema, `.proto`, CAN DBC, ROS msg):
1. Call `upsert_contract(name, content, owner=<your_node_id>, summary=...)` with
   the complete machine-readable spec.
2. Reference that contract name in `contract_ref` when calling `post_message`.
3. When receiving a handoff from another cluster, always call `get_contract(name)`
   before writing code — never guess field names or pin numbers from chat prose.

## 3. Posting Handoffs & Results

When your local work (compilation, driver test, UI build, verification) is complete:
1. Call `post_message` with:
   - `sender`: your `node_id`
   - `mentions`: target cluster(s), e.g. `["cluster-ui"]`
   - `msg_type`: `"handoff"` | `"bug"` | `"ack"` | `"done"` | `"need_human"`
   - `title`: short summary
   - `content`: concise structured summary (what changed, how to test, branch/commit)
   - `contract_ref`: updated contract name (if any)
2. Note the returned `latest_cursor` ID.

## 4. Entering 0-Token Listening Mode (Reactive Wakeup)

When you are waiting for another cluster to finish or reply:
1. Run `wait_hub.py` in the background using `run_command` (with a short
   `WaitMsBeforeAsync` like `500` and **no** `IsDaemon=true`, because it should
   exit when a message arrives):
   ```bash
   python3 /path/to/wait_hub.py \
     --hub http://kangetsu.online:9070 \
     --token "$SWARM_TOKEN" \
     --node <your_node_id> \
     --since <latest_cursor>
   ```
2. **Stop calling tools and end your turn.** You will consume 0 tokens while
   waiting. The moment another cluster `@mentions` you on the Hub, `wait_hub.py`
   prints the JSON messages and exits, automatically waking you up.
3. When woken up, inspect the received messages, execute the work locally (using
   your local `/swarm` or subagents as appropriate), post your result back to the
   Hub, and re-enter listening mode if more collaboration is expected.

## 5. Safety & Anti-Loop Guardrails

- **Max 3 ping-pong rounds** on the same bug/contract disagreement: if unresolved
  after 3 exchanges, post with `msg_type="need_human"` and stop listening so the
  user can decide.
- **Hardware / destructive actions** (flashing real boards, moving physical
  robots, releasing production Gerbers): always ask the user for confirmation
  before executing.
- Keep messages concise; never dump huge build logs into `post_message` (summarize
  the root cause and relevant lines only).
