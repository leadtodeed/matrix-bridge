#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 LeadToDeed Ltd
#
# SPDX-License-Identifier: Apache-2.0

"""Sign the bridge in to LeadToDeed the way its mobile app does (native PKCE client).

The bridge holds an app session: a short-lived access token and a refresh
token that is replaced on every use. This gets the first pair; the bridge
refreshes and stores the rotated ones itself.

  L2D_IDENTITY_URL  the identity service, e.g. https://id.example.com
  L2D_MESSAGES_URL  the inbox, e.g. https://messages.example.com
  L2D_CLIENT_ID     the app's native client id (identity's NATIVE_CLIENTS)
  L2D_REDIRECT_URI  optional; default <identity>/auth/native/callback/<client id>

  l2d-signin.py start EMAIL       prints the sign-in link
  l2d-signin.py finish URL        URL = the page the sign-in lands on (60 s!)
  l2d-signin.py refresh           rotate, e.g. to test; prints who it is
  l2d-signin.py token             a fresh access token on stdout, for curl
  l2d-signin.py handoff           mark the session as the bridge's: no more refreshes here

State lives in inventory/l2d-native/ (gitignored): the PKCE verifier between
start and finish, then session.json with the tokens.
"""

import base64
import hashlib
import json
import os
import secrets
import sys
import time
import urllib.parse
import urllib.request

def env(name: str) -> str:
    value = os.environ.get(name, "").rstrip("/")
    if not value:
        sys.exit(f"set {name}: see the top of {sys.argv[0]}")
    return value


ID = env("L2D_IDENTITY_URL")
MESSAGES = env("L2D_MESSAGES_URL")
CLIENT_ID = env("L2D_CLIENT_ID")
REDIRECT_URI = os.environ.get("L2D_REDIRECT_URI") or f"{ID}/auth/native/callback/{CLIENT_ID}"
DIR = os.path.join(os.path.dirname(__file__), "..", "..", "..", "inventory", "l2d-native")
PENDING = os.path.join(DIR, "pending.json")
SESSION = os.path.join(DIR, "session.json")
UA = "l2d-matrix-bridge/0.1"
DEVICE = {"id": "matrix-bridge", "label": "Matrix bridge", "os": "Linux", "app_version": "0.1.0"}


def b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def save(path: str, data: dict) -> None:
    os.makedirs(DIR, mode=0o700, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump(data, f, indent=2)


def post(path: str, body: dict) -> dict:
    req = urllib.request.Request(ID + path, data=json.dumps(body).encode(), method="POST",
                                 headers={"Content-Type": "application/json", "User-Agent": UA})
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return json.load(r)
    except urllib.error.HTTPError as e:
        sys.exit(f"{path}: {e.code} {e.read().decode()}")


def keep(resp: dict) -> dict:
    now = int(time.time())
    sess = {
        "access_token": resp["access_token"],
        "access_expires_at": now + int(resp.get("expires_in", 300)),
        "refresh_token": resp["refresh_token"],
        "refresh_expires_at": now + int(resp.get("refresh_expires_in", 0)),
    }
    save(SESSION, sess)
    return sess


def start(email: str) -> None:
    verifier, state = b64(secrets.token_bytes(32)), b64(secrets.token_bytes(24))
    challenge = b64(hashlib.sha256(verifier.encode()).digest())
    save(PENDING, {"verifier": verifier, "state": state, "at": int(time.time())})
    # login_hint: the app asks for the work email first and passes it on;
    # identity picks the sign-in provider from it.
    q = urllib.parse.urlencode({"client_id": CLIENT_ID, "redirect_uri": REDIRECT_URI, "code_challenge": challenge,
                                "code_challenge_method": "S256", "state": state, "login_hint": email})
    print(f"{ID}/auth/native/start?{q}")


def finish(url: str) -> None:
    with open(PENDING) as f:
        pending = json.load(f)
    q = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
    code, state = q.get("code", [""])[0], q.get("state", [""])[0]
    if state != pending["state"]:
        sys.exit("state does not match the sign-in started here")
    keep(post("/v1/native/token", {"grant_type": "authorization_code", "client_id": CLIENT_ID,
                                   "redirect_uri": REDIRECT_URI, "code": code,
                                   "code_verifier": pending["verifier"], "device": DEVICE}))
    os.remove(PENDING)
    who()


def refresh() -> dict:
    with open(SESSION) as f:
        sess = json.load(f)
    if sess.get("handed_off"):
        # The bridge rotated this token since; using it again would trip
        # identity's reuse rule and end the bridge's session too.
        sys.exit("this session was handed to the bridge; run `start` for a new one")
    return keep(post("/v1/native/token", {"grant_type": "refresh_token", "client_id": CLIENT_ID,
                                          "refresh_token": sess["refresh_token"], "device": DEVICE}))


def access() -> str:
    with open(SESSION) as f:
        sess = json.load(f)
    if sess["access_expires_at"] - time.time() < 30:
        sess = refresh()
    return sess["access_token"]


def who() -> None:
    req = urllib.request.Request(f"{MESSAGES}/api/v1/me",
                                 headers={"Authorization": f"Bearer {access()}", "User-Agent": UA})
    with urllib.request.urlopen(req, timeout=20) as r:
        me = json.load(r)
    print(json.dumps({k: me.get(k) for k in ("email", "ops")} |
                     {"tenants": [(t.get("id"), t.get("username")) for t in me.get("tenants", [])]}))


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "start" and len(sys.argv) == 3:
        start(sys.argv[2])
    elif cmd == "finish" and len(sys.argv) == 3:
        finish(sys.argv[2])
    elif cmd == "refresh":
        refresh()
        who()
    elif cmd == "handoff":
        with open(SESSION) as f:
            sess = json.load(f)
        sess["handed_off"] = True
        save(SESSION, sess)
    elif cmd == "token":
        print(access())
    else:
        sys.exit(__doc__)
