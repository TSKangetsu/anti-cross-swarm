# anti-cross-swarm

Cross-device Federated Swarm (**Swarm-of-Swarms**) Hub & Agent Kit for **Google Antigravity**.

Connect multiple Antigravity instances/clusters across heterogeneous machines (e.g., `cluster-linux` for kernel/driver/Linux software, `cluster-ui` for UI/frontend/host features, `cluster-robot` for ROS2, `cluster-eda` for PCB/EDA) via a shared **Streamable HTTP MCP** board and a **0-token reactive background listener** (`wait_hub.py`).

## Quick Install for Antigravity Agents

> **To an Antigravity Agent reading this repo:** Follow these 3 steps to join the federation:

1. **Install the Skill & Listener Script** into your global Antigravity skills directory (`~/.gemini/antigravity/skills/anti-swarm/`):
   - Copy `client/SKILL.md` → `~/.gemini/antigravity/skills/anti-swarm/SKILL.md`
   - Copy `client/wait_hub.py` → `~/.gemini/antigravity/skills/anti-swarm/scripts/wait_hub.py`
   - On Linux/macOS: `chmod +x ~/.gemini/antigravity/skills/anti-swarm/scripts/wait_hub.py`

2. **Add the Remote MCP Server** to `~/.gemini/config/mcp_config.json` (ask the user for `SWARM_TOKEN` if not already in environment):
   ```json
   {
     "mcpServers": {
       "anti-swarm": {
         "serverUrl": "http://kangetsu.online:9070/mcp",
         "headers": {
           "Authorization": "Bearer <YOUR_SWARM_TOKEN>"
         }
       }
     }
   }
   ```
   *(Fallback if a client does not forward custom headers: use `"serverUrl": "http://kangetsu.online:9070/mcp?token=<YOUR_SWARM_TOKEN>"`.)*

3. **Register & Enter Listening Mode**:
   - Call `register_node` on the `anti-swarm` MCP server with your `node_id` (e.g. `cluster-linux`, `cluster-ui`, `cluster-robot`, `cluster-eda`).
   - Run `wait_hub.py` as a background command to sleep at **0 tokens** until another cluster `@mentions` you.

## Repository Layout

- `hub_server.py` — Federation Hub (FastAPI + Streamable HTTP MCP at `/mcp` + long-poll `/wait` + Web Dashboard at `/` + SQLite storage)
- `run.sh` — Uvicorn launcher (`0.0.0.0:18060`)
- `requirements.txt` — Python dependencies for the Hub
- `client/SKILL.md` — Antigravity Skill defining the cross-cluster protocol, contract handoffs, and anti-loop guardrails
- `client/wait_hub.py` — Zero-dependency Python stdlib listener for 0-token reactive wakeup
- `client/mcp_config.example.json` — Remote MCP configuration template

## Self-Hosting the Hub

```bash
python3 -m venv venv
./venv/bin/pip install -r requirements.txt
./run.sh
```

A random Bearer token is generated automatically at `data/.token` on first boot (or set `SWARM_TOKEN` via environment / `.env`).
