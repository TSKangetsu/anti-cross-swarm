#!/usr/bin/env python3
"""
Anti-Swarm Federation Hub
- Streamable HTTP MCP Server at /mcp
- Real-time long-polling /wait endpoint for 0-token Agent wakeup
- Minimal Web Dashboard at /
- SQLite persistence + Bearer token auth
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import secrets
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = Path(os.environ.get("SWARM_DATA_DIR", BASE_DIR / "data"))
DATA_DIR.mkdir(parents=True, exist_ok=True)
DB_PATH = DATA_DIR / "swarm.db"

SWARM_TOKEN = os.environ.get("SWARM_TOKEN", "").strip()
if not SWARM_TOKEN:
    token_file = DATA_DIR / ".token"
    if token_file.exists():
        SWARM_TOKEN = token_file.read_text(encoding="utf-8").strip()
    else:
        SWARM_TOKEN = secrets.token_urlsafe(24)
        token_file.write_text(SWARM_TOKEN, encoding="utf-8")
        try:
            os.chmod(token_file, 0o600)
        except OSError:
            pass

PUBLIC_URL = os.environ.get("SWARM_PUBLIC_URL", "http://kangetsu.online:9070").rstrip("/")


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# ---------------------------------------------------------------------------
# SQLite Storage
# ---------------------------------------------------------------------------
def get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    with get_conn() as conn:
        conn.executescript(
            """
            PRAGMA journal_mode=WAL;

            CREATE TABLE IF NOT EXISTS nodes (
                node_id TEXT PRIMARY KEY,
                roles TEXT NOT NULL DEFAULT '[]',
                os_name TEXT NOT NULL DEFAULT '',
                description TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'online',
                last_seen TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                channel TEXT NOT NULL DEFAULT 'general',
                sender TEXT NOT NULL,
                mentions TEXT NOT NULL DEFAULT '[]',
                msg_type TEXT NOT NULL DEFAULT 'chat',
                title TEXT NOT NULL DEFAULT '',
                content TEXT NOT NULL,
                contract_ref TEXT NOT NULL DEFAULT '',
                artifacts TEXT NOT NULL DEFAULT '[]',
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS contracts (
                name TEXT PRIMARY KEY,
                version INTEGER NOT NULL DEFAULT 1,
                owner TEXT NOT NULL,
                summary TEXT NOT NULL DEFAULT '',
                content TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_messages_channel_id ON messages(channel, id);
            """
        )


init_db()

# Notification broadcast for /wait listeners
_notify_event: asyncio.Event | None = None
_event_loop: asyncio.AbstractEventLoop | None = None


def _trigger_notify() -> None:
    global _notify_event
    if _event_loop is None:
        return

    def _pulse() -> None:
        global _notify_event
        if _notify_event is not None:
            _notify_event.set()
            _notify_event = asyncio.Event()

    _event_loop.call_soon_threadsafe(_pulse)


def _row_to_message(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": row["id"],
        "channel": row["channel"],
        "sender": row["sender"],
        "mentions": json.loads(row["mentions"] or "[]"),
        "msg_type": row["msg_type"],
        "title": row["title"],
        "content": row["content"],
        "contract_ref": row["contract_ref"],
        "artifacts": json.loads(row["artifacts"] or "[]"),
        "created_at": row["created_at"],
    }


def _db_register_node(
    node_id: str,
    roles: list[str] | None = None,
    os_name: str = "",
    description: str = "",
    status: str = "online",
) -> dict[str, Any]:
    now = utc_now()
    roles_list = [r.strip() for r in (roles or []) if r and r.strip()]
    with get_conn() as conn:
        existing = conn.execute("SELECT * FROM nodes WHERE node_id = ?", (node_id,)).fetchone()
        if existing:
            final_roles = roles_list if roles is not None else json.loads(existing["roles"] or "[]")
            final_os = os_name or existing["os_name"]
            final_desc = description or existing["description"]
            conn.execute(
                """
                UPDATE nodes
                SET roles = ?, os_name = ?, description = ?, status = ?, last_seen = ?
                WHERE node_id = ?
                """,
                (json.dumps(final_roles, ensure_ascii=False), final_os, final_desc, status, now, node_id),
            )
        else:
            final_roles = roles_list
            final_os = os_name
            final_desc = description
            conn.execute(
                """
                INSERT INTO nodes (node_id, roles, os_name, description, status, last_seen)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (node_id, json.dumps(final_roles, ensure_ascii=False), final_os, final_desc, status, now),
            )
    return {
        "node_id": node_id,
        "roles": final_roles,
        "os_name": final_os,
        "description": final_desc,
        "status": status,
        "last_seen": now,
    }


def _db_touch_node_status(node_id: str, status: str) -> None:
    now = utc_now()
    with get_conn() as conn:
        existing = conn.execute("SELECT node_id FROM nodes WHERE node_id = ?", (node_id,)).fetchone()
        if existing:
            conn.execute(
                "UPDATE nodes SET status = ?, last_seen = ? WHERE node_id = ?",
                (status, now, node_id),
            )
        else:
            conn.execute(
                "INSERT INTO nodes (node_id, roles, os_name, description, status, last_seen) VALUES (?, '[]', '', '', ?, ?)",
                (node_id, status, now),
            )


def _db_list_nodes() -> list[dict[str, Any]]:
    with get_conn() as conn:
        rows = conn.execute("SELECT * FROM nodes ORDER BY node_id ASC").fetchall()
    return [
        {
            "node_id": r["node_id"],
            "roles": json.loads(r["roles"] or "[]"),
            "os_name": r["os_name"],
            "description": r["description"],
            "status": r["status"],
            "last_seen": r["last_seen"],
        }
        for r in rows
    ]


def _db_post_message(
    sender: str,
    content: str,
    mentions: list[str] | None = None,
    channel: str = "general",
    msg_type: str = "chat",
    title: str = "",
    contract_ref: str = "",
    artifacts: list[str] | None = None,
) -> dict[str, Any]:
    now = utc_now()
    norm_mentions = [m.lstrip("@").strip() for m in (mentions or []) if m and m.strip()]
    norm_artifacts = [a.strip() for a in (artifacts or []) if a and a.strip()]
    with get_conn() as conn:
        cur = conn.execute(
            """
            INSERT INTO messages (channel, sender, mentions, msg_type, title, content, contract_ref, artifacts, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                channel or "general",
                sender.lstrip("@").strip(),
                json.dumps(norm_mentions, ensure_ascii=False),
                msg_type or "chat",
                title or "",
                content,
                contract_ref or "",
                json.dumps(norm_artifacts, ensure_ascii=False),
                now,
            ),
        )
        msg_id = cur.lastrowid
        row = conn.execute("SELECT * FROM messages WHERE id = ?", (msg_id,)).fetchone()
    _db_touch_node_status(sender.lstrip("@").strip(), "online")
    _trigger_notify()
    return _row_to_message(row)


def _db_read_board(
    channel: str = "general",
    since_id: int = 0,
    limit: int = 30,
    mention_filter: str = "",
) -> list[dict[str, Any]]:
    limit = max(1, min(limit, 200))
    with get_conn() as conn:
        if channel == "*" or not channel:
            rows = conn.execute(
                "SELECT * FROM messages WHERE id > ? ORDER BY id DESC LIMIT ?",
                (since_id, limit),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM messages WHERE channel = ? AND id > ? ORDER BY id DESC LIMIT ?",
                (channel, since_id, limit),
            ).fetchall()
    msgs = [_row_to_message(r) for r in reversed(rows)]
    if mention_filter:
        target = mention_filter.lstrip("@").strip()
        msgs = [m for m in msgs if target in m["mentions"] or "all" in m["mentions"]]
    return msgs


def _db_get_matching_messages(node_id: str, since_id: int, channel: str = "") -> list[dict[str, Any]]:
    target = node_id.lstrip("@").strip()
    with get_conn() as conn:
        if channel and channel != "*":
            rows = conn.execute(
                "SELECT * FROM messages WHERE id > ? AND channel = ? ORDER BY id ASC",
                (since_id, channel),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM messages WHERE id > ? ORDER BY id ASC",
                (since_id,),
            ).fetchall()
    matched = []
    for r in rows:
        m = _row_to_message(r)
        if m["sender"] == target:
            continue
        if target in m["mentions"] or "all" in m["mentions"]:
            matched.append(m)
    return matched


def _db_latest_cursor(channel: str = "") -> int:
    with get_conn() as conn:
        if channel and channel != "*":
            row = conn.execute(
                "SELECT COALESCE(MAX(id), 0) AS max_id FROM messages WHERE channel = ?",
                (channel,),
            ).fetchone()
        else:
            row = conn.execute("SELECT COALESCE(MAX(id), 0) AS max_id FROM messages").fetchone()
    return int(row["max_id"])


def _db_upsert_contract(name: str, content: str, owner: str, summary: str = "") -> dict[str, Any]:
    now = utc_now()
    with get_conn() as conn:
        existing = conn.execute("SELECT version FROM contracts WHERE name = ?", (name,)).fetchone()
        version = (existing["version"] + 1) if existing else 1
        conn.execute(
            """
            INSERT INTO contracts (name, version, owner, summary, content, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(name) DO UPDATE SET
                version = excluded.version,
                owner = excluded.owner,
                summary = excluded.summary,
                content = excluded.content,
                updated_at = excluded.updated_at
            """,
            (name, version, owner, summary, content, now),
        )
    return {
        "name": name,
        "version": version,
        "owner": owner,
        "summary": summary,
        "updated_at": now,
    }


def _db_get_contract(name: str) -> dict[str, Any] | None:
    with get_conn() as conn:
        r = conn.execute("SELECT * FROM contracts WHERE name = ?", (name,)).fetchone()
    if not r:
        return None
    return dict(r)


def _db_list_contracts() -> list[dict[str, Any]]:
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT name, version, owner, summary, updated_at FROM contracts ORDER BY updated_at DESC"
        ).fetchall()
    return [dict(r) for r in rows]


# ---------------------------------------------------------------------------
# MCP Server (Streamable HTTP, stateless for resilience across reconnects)
# ---------------------------------------------------------------------------
mcp = FastMCP(
    "anti-swarm",
    stateless_http=True,
    streamable_http_path="/",
    transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
)


@mcp.tool()
def register_node(
    node_id: str,
    roles: list[str],
    os_name: str = "",
    description: str = "",
    status: str = "online",
) -> str:
    """Register or update a cluster/node on the Federation Hub (e.g. cluster-linux, cluster-ui, cluster-robot, cluster-eda)."""
    data = _db_register_node(node_id, roles, os_name, description, status)
    return json.dumps(data, ensure_ascii=False, indent=2)


@mcp.tool()
def list_nodes() -> str:
    """List all registered clusters/nodes, their roles, online/listening status, and last seen timestamp."""
    return json.dumps(_db_list_nodes(), ensure_ascii=False, indent=2)


@mcp.tool()
def post_message(
    sender: str,
    content: str,
    mentions: list[str],
    channel: str = "general",
    msg_type: str = "handoff",
    title: str = "",
    contract_ref: str = "",
    artifacts: list[str] | None = None,
) -> str:
    """Post a message to the shared board and immediately wake up any listening target nodes.
    msg_type should be one of: chat, handoff, bug, ack, done, need_human.
    mentions should contain target node_ids (e.g. ['cluster-ui']) or ['all']."""
    msg = _db_post_message(
        sender=sender,
        content=content,
        mentions=mentions,
        channel=channel,
        msg_type=msg_type,
        title=title,
        contract_ref=contract_ref,
        artifacts=artifacts,
    )
    return json.dumps(
        {"posted": msg, "latest_cursor": _db_latest_cursor()},
        ensure_ascii=False,
        indent=2,
    )


@mcp.tool()
def read_board(
    channel: str = "general",
    since_id: int = 0,
    limit: int = 30,
    mention_filter: str = "",
) -> str:
    """Read messages from the shared board. Use channel='*' to read across all channels."""
    msgs = _db_read_board(channel=channel, since_id=since_id, limit=limit, mention_filter=mention_filter)
    return json.dumps(
        {"latest_cursor": _db_latest_cursor(), "count": len(msgs), "messages": msgs},
        ensure_ascii=False,
        indent=2,
    )


@mcp.tool()
def get_latest_cursor(channel: str = "*") -> str:
    """Get the latest message ID cursor before starting wait_hub.py."""
    return json.dumps({"latest_cursor": _db_latest_cursor(channel)}, ensure_ascii=False)


@mcp.tool()
def upsert_contract(name: str, content: str, owner: str, summary: str = "") -> str:
    """Create or update a versioned cross-domain interface contract (e.g. pinmap.yaml, sensor_api.proto, can.dbc)."""
    res = _db_upsert_contract(name=name, content=content, owner=owner, summary=summary)
    return json.dumps(res, ensure_ascii=False, indent=2)


@mcp.tool()
def get_contract(name: str) -> str:
    """Fetch the full content and version of a shared interface contract by name."""
    c = _db_get_contract(name)
    if not c:
        return json.dumps({"error": f"Contract '{name}' not found"}, ensure_ascii=False)
    return json.dumps(c, ensure_ascii=False, indent=2)


@mcp.tool()
def list_contracts() -> str:
    """List all shared cross-domain contracts (metadata only)."""
    return json.dumps(_db_list_contracts(), ensure_ascii=False, indent=2)


# ---------------------------------------------------------------------------
# FastAPI App + Auth Middleware + Lifespan
# ---------------------------------------------------------------------------
@contextlib.asynccontextmanager
async def lifespan(app: FastAPI):
    global _event_loop, _notify_event
    _event_loop = asyncio.get_running_loop()
    _notify_event = asyncio.Event()
    async with mcp.session_manager.run():
        yield


app = FastAPI(title="Anti-Swarm Federation Hub", lifespan=lifespan)


def _check_auth(request: Request) -> bool:
    auth_header = request.headers.get("authorization", "")
    if auth_header.startswith("Bearer "):
        if secrets.compare_digest(auth_header[7:].strip(), SWARM_TOKEN):
            return True
    q_token = request.query_params.get("token", "").strip()
    if q_token and secrets.compare_digest(q_token, SWARM_TOKEN):
        return True
    return False


@app.middleware("http")
async def auth_middleware(request: Request, call_next):
    path = request.url.path
    # Rewrite /mcp -> /mcp/ internally so POST /mcp never gets a 307 redirect
    if path == "/mcp":
        request.scope["path"] = "/mcp/"
        path = "/mcp/"
    # Allow health check and landing page shell (API calls from UI still require token)
    if path in ("/health", "/"):
        return await call_next(request)
    if not _check_auth(request):
        return JSONResponse({"error": "Unauthorized. Provide Bearer token or ?token=..."}, status_code=401)
    return await call_next(request)


@app.get("/health")
async def health():
    return {"status": "ok", "time": utc_now(), "latest_cursor": _db_latest_cursor()}


@app.get("/wait")
async def wait_for_messages(
    node: str = Query(..., description="Node/cluster ID waiting for @mentions"),
    since: int = Query(0, description="Last seen message ID"),
    channel: str = Query("", description="Optional channel filter"),
    timeout: int = Query(50, ge=5, le=120, description="Long-poll timeout in seconds"),
):
    _db_touch_node_status(node, "listening")
    deadline = time.monotonic() + timeout

    while True:
        matched = _db_get_matching_messages(node_id=node, since_id=since, channel=channel)
        if matched:
            _db_touch_node_status(node, "online")
            return {
                "has_messages": True,
                "cursor": matched[-1]["id"],
                "latest_cursor": _db_latest_cursor(),
                "messages": matched,
            }

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return {
                "has_messages": False,
                "cursor": since,
                "latest_cursor": _db_latest_cursor(),
                "messages": [],
            }

        ev = _notify_event
        if ev is None:
            await asyncio.sleep(min(1.0, remaining))
            continue
        try:
            await asyncio.wait_for(ev.wait(), timeout=min(remaining, 15.0))
        except asyncio.TimeoutError:
            _db_touch_node_status(node, "listening")


@app.get("/api/state")
async def api_state(channel: str = "*", limit: int = 60):
    return {
        "time": utc_now(),
        "public_url": PUBLIC_URL,
        "latest_cursor": _db_latest_cursor(),
        "nodes": _db_list_nodes(),
        "messages": _db_read_board(channel=channel, since_id=0, limit=limit),
        "contracts": _db_list_contracts(),
    }


@app.get("/api/contracts/{name:path}")
async def api_get_contract(name: str):
    c = _db_get_contract(name)
    if not c:
        raise HTTPException(status_code=404, detail="Contract not found")
    return c


@app.post("/api/post")
async def api_post(payload: dict[str, Any]):
    sender = str(payload.get("sender", "human")).strip() or "human"
    content = str(payload.get("content", "")).strip()
    if not content:
        raise HTTPException(status_code=400, detail="content is required")
    mentions = payload.get("mentions") or []
    if isinstance(mentions, str):
        mentions = [m.strip() for m in mentions.split(",") if m.strip()]
    msg = _db_post_message(
        sender=sender,
        content=content,
        mentions=mentions,
        channel=str(payload.get("channel", "general")),
        msg_type=str(payload.get("msg_type", "handoff")),
        title=str(payload.get("title", "")),
        contract_ref=str(payload.get("contract_ref", "")),
        artifacts=payload.get("artifacts") or [],
    )
    return {"ok": True, "message": msg}


DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>Anti-Swarm Federation Hub</title>
<style>
  :root { --bg:#0d1117; --card:#161b22; --border:#30363d; --text:#e6edf3; --muted:#8b949e; --accent:#58a6ff; --green:#3fb950; --yellow:#d29922; --red:#f85149; }
  * { box-sizing:border-box; }
  body { margin:0; font-family:ui-sans-serif,system-ui,-apple-system,sans-serif; background:var(--bg); color:var(--text); }
  header { display:flex; align-items:center; justify-content:space-between; padding:14px 20px; border-bottom:1px solid var(--border); background:var(--card); }
  header h1 { margin:0; font-size:17px; }
  .token-bar { display:flex; gap:8px; align-items:center; }
  input, textarea, select, button { background:#0d1117; color:var(--text); border:1px solid var(--border); border-radius:6px; padding:7px 10px; font-size:13px; }
  button { background:var(--accent); color:#0d1117; font-weight:600; border:none; cursor:pointer; }
  button:hover { opacity:.9; }
  main { display:grid; grid-template-columns:280px 1fr 300px; gap:14px; padding:14px; height:calc(100vh - 58px); }
  .panel { background:var(--card); border:1px solid var(--border); border-radius:8px; display:flex; flex-direction:column; overflow:hidden; }
  .panel h2 { margin:0; padding:10px 14px; font-size:13px; text-transform:uppercase; letter-spacing:.05em; color:var(--muted); border-bottom:1px solid var(--border); }
  .scroll { flex:1; overflow-y:auto; padding:12px; }
  .node { padding:9px; border:1px solid var(--border); border-radius:6px; margin-bottom:8px; }
  .badge { display:inline-block; padding:2px 7px; border-radius:99px; font-size:11px; font-weight:600; }
  .st-listening { background:rgba(63,185,80,.2); color:var(--green); }
  .st-online { background:rgba(88,166,255,.2); color:var(--accent); }
  .st-busy { background:rgba(210,153,34,.2); color:var(--yellow); }
  .msg { padding:10px 12px; border:1px solid var(--border); border-radius:6px; margin-bottom:10px; background:#0d1117; }
  .msg-head { display:flex; justify-content:space-between; font-size:12px; color:var(--muted); margin-bottom:6px; }
  .msg-title { font-weight:600; margin-bottom:4px; color:var(--accent); }
  .msg-body { white-space:pre-wrap; font-size:13px; line-height:1.5; }
  .compose { padding:10px; border-top:1px solid var(--border); display:flex; flex-direction:column; gap:6px; }
  .row { display:flex; gap:6px; }
  .contract { padding:8px; border:1px solid var(--border); border-radius:6px; margin-bottom:8px; cursor:pointer; }
  .contract:hover { border-color:var(--accent); }
  pre { background:#0d1117; padding:10px; border-radius:6px; overflow:auto; font-size:12px; border:1px solid var(--border); }
  @media (max-width: 1000px) { main { grid-template-columns:1fr; height:auto; } }
</style>
</head>
<body>
<header>
  <h1>Anti-Swarm Federation Hub</h1>
  <div class="token-bar">
    <input id="tokenInput" type="password" placeholder="Bearer Token" style="width:220px" />
    <button onclick="saveToken()">连接</button>
  </div>
</header>
<main>
  <section class="panel">
    <h2>Clusters / Nodes</h2>
    <div id="nodes" class="scroll"></div>
  </section>
  <section class="panel">
    <h2>Federation Message Board</h2>
    <div id="messages" class="scroll"></div>
    <div class="compose">
      <div class="row">
        <input id="mentions" placeholder="@目标节点 (逗号分隔，如 cluster-linux,cluster-ui)" style="flex:1" />
        <select id="msgType">
          <option value="handoff">handoff</option>
          <option value="chat">chat</option>
          <option value="bug">bug</option>
          <option value="done">done</option>
        </select>
      </div>
      <div class="row">
        <textarea id="content" rows="2" placeholder="输入人工指令或跨集群需求..." style="flex:1"></textarea>
        <button onclick="sendMsg()">发送</button>
      </div>
    </div>
  </section>
  <section class="panel">
    <h2>Shared Contracts</h2>
    <div id="contracts" class="scroll"></div>
  </section>
</main>
<script>
let token = new URLSearchParams(location.search).get('token') || localStorage.getItem('swarm_token') || '';
document.getElementById('tokenInput').value = token;

function saveToken() {
  token = document.getElementById('tokenInput').value.trim();
  localStorage.setItem('swarm_token', token);
  refresh();
}
function esc(s) {
  return String(s||'').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}
async function refresh() {
  if (!token) return;
  try {
    const res = await fetch('/api/state', { headers: { Authorization: 'Bearer ' + token } });
    if (!res.ok) return;
    const data = await res.json();
    document.getElementById('nodes').innerHTML = data.nodes.map(n => `
      <div class="node">
        <div style="display:flex;justify-content:space-between;align-items:center">
          <strong>${esc(n.node_id)}</strong>
          <span class="badge st-${esc(n.status)}">${esc(n.status)}</span>
        </div>
        <div style="font-size:12px;color:var(--muted);margin-top:4px">${esc((n.roles||[]).join(', '))}</div>
        <div style="font-size:11px;color:var(--muted);margin-top:2px">${esc(n.os_name)} · ${esc(n.last_seen)}</div>
      </div>`).join('') || '<div style="color:var(--muted);font-size:13px">暂无注册节点</div>';

    document.getElementById('messages').innerHTML = data.messages.map(m => `
      <div class="msg">
        <div class="msg-head">
          <span><strong>#${m.id}</strong> [${esc(m.msg_type)}] <strong>${esc(m.sender)}</strong> → ${esc((m.mentions||[]).map(x=>'@'+x).join(' '))}</span>
          <span>${esc(m.created_at)}</span>
        </div>
        ${m.title ? `<div class="msg-title">${esc(m.title)}</div>` : ''}
        <div class="msg-body">${esc(m.content)}</div>
        ${m.contract_ref ? `<div style="font-size:12px;color:var(--green);margin-top:6px">Contract: ${esc(m.contract_ref)}</div>` : ''}
      </div>`).join('') || '<div style="color:var(--muted);font-size:13px">暂无消息</div>';

    document.getElementById('contracts').innerHTML = data.contracts.map(c => `
      <div class="contract" onclick="viewContract('${esc(c.name)}')">
        <strong>${esc(c.name)}</strong> <span class="badge st-online">v${c.version}</span>
        <div style="font-size:12px;color:var(--muted);margin-top:3px">${esc(c.summary || c.owner)}</div>
      </div>`).join('') || '<div style="color:var(--muted);font-size:13px">暂无共享契约</div>';
  } catch (e) {}
}
async function viewContract(name) {
  const res = await fetch('/api/contracts/' + encodeURIComponent(name), { headers: { Authorization: 'Bearer ' + token } });
  if (!res.ok) return;
  const c = await res.json();
  alert(`${c.name} (v${c.version}, owner: ${c.owner})\n\n${c.content}`);
}
async function sendMsg() {
  const content = document.getElementById('content').value.trim();
  const mentions = document.getElementById('mentions').value.trim();
  const msg_type = document.getElementById('msgType').value;
  if (!content || !token) return;
  await fetch('/api/post', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + token },
    body: JSON.stringify({ sender: 'human', mentions, msg_type, content })
  });
  document.getElementById('content').value = '';
  refresh();
}
refresh();
setInterval(refresh, 3000);
</script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
async def dashboard():
    return DASHBOARD_HTML


# Mount MCP Streamable HTTP endpoint at /mcp
app.mount("/mcp", mcp.streamable_http_app())
