#!/usr/bin/env python3
"""
Anti-Swarm 0-Token Background Listener (Python stdlib only, zero dependencies).
Blocks silently until a message mentioning --node arrives on the Federation Hub,
then prints the JSON payload and exits 0 to immediately wake up Antigravity.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request


def main() -> int:
    parser = argparse.ArgumentParser(description="Wait for @mention messages from Anti-Swarm Hub")
    parser.add_argument("--hub", default=os.environ.get("SWARM_HUB_URL", "http://kangetsu.online:9070"), help="Hub base URL")
    parser.add_argument("--token", default=os.environ.get("SWARM_TOKEN", ""), help="Bearer token")
    parser.add_argument("--node", required=True, help="This cluster/node ID (e.g. cluster-linux, cluster-ui)")
    parser.add_argument("--since", type=int, default=0, help="Last seen message ID cursor")
    parser.add_argument("--channel", default="", help="Optional channel filter")
    parser.add_argument("--poll-timeout", type=int, default=50, help="Single HTTP long-poll timeout (seconds)")
    args = parser.parse_args()

    if not args.token:
        sys.stderr.write("ERROR: --token or SWARM_TOKEN env var is required.\n")
        return 2

    hub = args.hub.rstrip("/")
    since = args.since
    backoff = 2

    while True:
        params = {
            "node": args.node,
            "since": str(since),
            "timeout": str(args.poll_timeout),
        }
        if args.channel:
            params["channel"] = args.channel
        url = f"{hub}/wait?{urllib.parse.urlencode(params)}"
        req = urllib.request.Request(
            url,
            headers={
                "Authorization": f"Bearer {args.token}",
                "Accept": "application/json",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=args.poll_timeout + 15) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                backoff = 2
                if data.get("has_messages"):
                    print(json.dumps(data, ensure_ascii=False, indent=2))
                    sys.stdout.flush()
                    return 0
                # Heartbeat timeout without messages -> keep waiting silently
                since = max(since, int(data.get("cursor", since)))
        except urllib.error.HTTPError as e:
            if e.code == 401:
                sys.stderr.write("ERROR: 401 Unauthorized. Check your SWARM_TOKEN.\n")
                return 1
            sys.stderr.write(f"[wait_hub] HTTP {e.code}, retrying in {backoff}s...\n")
            sys.stderr.flush()
            time.sleep(backoff)
            backoff = min(backoff * 2, 30)
        except Exception as e:
            sys.stderr.write(f"[wait_hub] Connection error ({e}), retrying in {backoff}s...\n")
            sys.stderr.flush()
            time.sleep(backoff)
            backoff = min(backoff * 2, 30)


if __name__ == "__main__":
    raise SystemExit(main())
