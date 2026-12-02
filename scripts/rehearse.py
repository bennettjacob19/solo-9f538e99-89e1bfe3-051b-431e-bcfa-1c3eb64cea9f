#!/usr/bin/env python3
"""Live rehearsal against a running drill server.

Drives the whole drill over HTTP and prints PASS/FAIL per check:

  1. baseline longest-prefix and same-prefix priority selection;
  2. restart: retained (stale) routes keep forwarding;
  3. new-session re-announce applies immediately; old-session messages ignored;
  4. withdraw on the active session falls back per longest-prefix-match;
  5. no matching route => probe not sent;
  6. End-of-RIB drops only unrefreshed stale routes, backup keeps forwarding;
  7. grace expiry drops the remaining stale routes, backup takes over.

Usage: python3 scripts/rehearse.py [base_url]   (default http://127.0.0.1:8000)
"""

import concurrent.futures
import json
import sys
import time
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
FAILURES = []


def call(method, path, payload=None, params=""):
    url = BASE + path + (f"?{params}" if params else "")
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            raw = resp.read().decode()
            if "application/json" not in resp.headers.get("content-type", ""):
                return resp.status, raw[:80]
            return resp.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode()
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, raw


def check(name, ok, detail):
    print(f"[{'PASS' if ok else 'FAIL'}] {name}: {detail}")
    if not ok:
        FAILURES.append(name)


def probe(dest):
    code, body = call("POST", "/probe", {"destination": dest})
    if code != 200:
        raise SystemExit(f"probe {dest} failed: HTTP {code} {body}")
    return body


def announce(nb, prefix, hop=None):
    payload = {"prefix": prefix}
    if hop:
        payload["next_hop"] = hop
    code, body = call("POST", f"/neighbours/{nb}/announce", payload)
    check(f"announce {nb} {prefix}", code == 200, body.get("action", body) if isinstance(body, dict) else body)
    return body


def main():
    call("POST", "/reset")

    code, _ = call("POST", "/setup", {
        "primary": {"name": "primary", "address": "127.0.0.1", "priority": 100, "primary": True},
        "secondary": {"name": "backup", "address": "127.0.0.2", "priority": 50, "grace_seconds": 10},
    })
    check("setup primary/secondary", code == 200, f"HTTP {code}")

    for nb, prefix, hop in [
        ("primary", "10.10.0.0/16", "127.0.0.1"),
        ("primary", "10.10.4.0/24", "127.0.0.1"),
        ("backup", "10.10.0.0/16", "127.0.0.2"),
        ("backup", "10.20.0.0/16", "127.0.0.2"),
    ]:
        announce(nb, prefix, hop)

    p = probe("10.10.4.5")
    check("baseline longest-prefix", p["sent"] and p["selected_neighbour"] == "primary" and p["prefix"] == "10.10.4.0/24" and not p["used_stale_route"],
          f"selected={p['selected_neighbour']} prefix={p['prefix']} stale={p['used_stale_route']} recv={p['received_neighbour']}")

    p = probe("10.10.1.5")
    check("same-prefix priority /16", p["selected_neighbour"] == "primary" and p["priority"] == 100,
          f"selected={p['selected_neighbour']} prefix={p['prefix']} priority={p['priority']}")

    code, r = call("POST", "/neighbours/primary/restart", params="grace_seconds=30")
    check("restart starts grace", code == 200 and r["neighbour"]["restarting"] and r["neighbour"]["grace_remaining"] > 0,
          f"session=v{r['neighbour']['session']} retained={r['retained_routes']} remaining={r['neighbour']['grace_remaining']}s")

    p = probe("10.10.4.5")
    check("retained route forwards (stale)", p["sent"] and p["used_stale_route"] and p["selected_neighbour"] == "primary" and p["received_neighbour"] == "primary",
          f"selected={p['selected_neighbour']} stale={p['used_stale_route']} udp={p['udp']['endpoint']} rtt={p['udp']['latency_ms']}ms")

    p = probe("10.20.1.1")
    check("backup route unaffected by primary restart", p["sent"] and p["selected_neighbour"] == "backup" and not p["used_stale_route"],
          f"selected={p['selected_neighbour']} stale={p['used_stale_route']}")

    announce("primary", "10.10.4.0/24", "127.0.0.1")
    p = probe("10.10.4.5")
    check("new-session update takes effect at once", p["sent"] and not p["used_stale_route"] and p["selected_neighbour"] == "primary",
          f"stale={p['used_stale_route']} selected={p['selected_neighbour']}")

    code, body = call("POST", "/neighbours/primary/announce", {"prefix": "10.10.9.0/24", "session": 1})
    check("old-session announce ignored", code == 200 and body["applied"] is False and body["action"] == "ignored old-session update",
          f"applied={body['applied']} action={body['action']}")
    code, body = call("POST", "/neighbours/primary/withdraw", {"prefix": "10.10.0.0/16", "session": 1})
    check("old-session withdraw ignored", code == 200 and body["applied"] is False,
          f"applied={body['applied']} existed={body['existed']}")
    code, body = call("POST", "/neighbours/primary/end-of-rib", {"session": 1})
    check("old-session End-of-RIB ignored", code == 200 and body["applied"] is False and body["grace_active"],
          f"applied={body['applied']} grace_active={body['grace_active']}")

    code, body = call("POST", "/neighbours/primary/withdraw", {"prefix": "10.10.4.0/24"})
    check("withdraw on active session applies", code == 200 and body["existed"], body)
    p = probe("10.10.4.5")
    check("after withdraw: LPM falls back to stale /16", p["sent"] and p["prefix"] == "10.10.0.0/16" and p["used_stale_route"],
          f"prefix={p['prefix']} stale={p['used_stale_route']} selected={p['selected_neighbour']}")

    p = probe("172.16.0.1")
    check("no route => not sent", p["sent"] is False and p["reason"] == "no route",
          f"sent={p['sent']} reason={p['reason']} received={p['received_neighbour']}")

    # Backup update during the grace period is applied normally.
    announce("backup", "10.30.0.0/16", "127.0.0.2")
    p = probe("10.30.0.5")
    check("backup update during grace forwards", p["sent"] and p["selected_neighbour"] == "backup",
          f"selected={p['selected_neighbour']} stale={p['used_stale_route']}")

    # --- EoR: close this restart, dropping primary's unrefreshed /16 ---
    code, eor = call("POST", "/neighbours/primary/end-of-rib", {})
    check("End-of-RIB drops only unrefreshed stale", code == 200 and eor["withdrawn"] == ["10.10.0.0/16"] and not eor["grace_active"],
          f"withdrawn={eor['withdrawn']} grace_active={eor['grace_active']}")
    p = probe("10.10.1.5")
    check("after EoR backup /16 takes over", p["sent"] and p["selected_neighbour"] == "backup" and not p["used_stale_route"],
          f"selected={p['selected_neighbour']} stale={p['used_stale_route']}")

    # --- Second restart: refresh only the /24, EoR must keep it ---
    announce("primary", "10.10.0.0/16", "127.0.0.1")
    announce("primary", "10.10.4.0/24", "127.0.0.1")
    code, r = call("POST", "/neighbours/primary/restart", params="grace_seconds=30")
    check("second restart", code == 200 and r["neighbour"]["session"] == 3, f"session=v{r['neighbour']['session']}")
    announce("primary", "10.10.4.0/24", "127.0.0.1")
    code, eor = call("POST", "/neighbours/primary/end-of-rib", {})
    check("EoR keeps refreshed route", code == 200 and eor["withdrawn"] == ["10.10.0.0/16"],
          f"withdrawn={eor['withdrawn']}")
    p = probe("10.10.4.5")
    check("refreshed route survives EoR", p["sent"] and p["selected_neighbour"] == "primary" and not p["used_stale_route"],
          f"selected={p['selected_neighbour']} prefix={p['prefix']} stale={p['used_stale_route']}")

    # --- Third restart with short grace: expiry fallback ---
    code, r = call("POST", "/neighbours/primary/restart", params="grace_seconds=10")
    check("third restart, 10s grace", code == 200 and r["neighbour"]["grace_remaining"] == 10,
          f"session=v{r['neighbour']['session']} remaining={r['neighbour']['grace_remaining']}s")
    p = probe("10.10.4.5")
    check("retained route forwards before expiry", p["sent"] and p["used_stale_route"], f"stale={p['used_stale_route']}")
    code, adv = call("POST", "/clock/advance", {"seconds": 6})
    check("clock below deadline: no expiry", code == 200 and adv["expired"] == [] and adv["clock"] == 6,
          f"clock={adv['clock']} expired={adv['expired']}")
    p = probe("10.10.4.5")
    check("still forwarding at 6s", p["sent"] and p["used_stale_route"], f"stale={p['used_stale_route']}")
    code, adv = call("POST", "/clock/advance", {"seconds": 5})
    check("grace expiry drops unrefreshed routes", code == 200 and adv["expired"] and adv["expired"][0]["neighbour"] == "primary",
          f"clock={adv['clock']} expired={adv['expired']}")
    p = probe("10.10.4.5")
    check("after expiry backup /16 takes over", p["sent"] and p["selected_neighbour"] == "backup" and not p["used_stale_route"] and p["prefix"] == "10.10.0.0/16",
          f"selected={p['selected_neighbour']} prefix={p['prefix']} stale={p['used_stale_route']}")

    code, receipts = call("GET", "/receipts", params="limit=20")
    receiving = [r for r in receipts["receipts"] if r["received_by"]]
    check("UDP receipts show endpoint identity",
          len(receiving) > 0 and all(r["declared_next_hop"] for r in receiving),
          f"endpoints={[(e['name'], e['address']) for e in receipts['endpoints']]} receipts={len(receiving)}")

    code, state = call("GET", "/state")
    primary = next(n for n in state["neighbours"] if n["name"] == "primary")
    check("stats: ignored old-session messages", primary["stats"]["old_session_messages_ignored"] == 3,
          f"ignored={primary['stats']['old_session_messages_ignored']} eor_drops={primary['stats']['stale_withdrawn_on_eor']} expiry_drops={primary['stats']['stale_withdrawn_on_expiry']}")

    code, _ = call("GET", "/docs")
    check("/docs available", code == 200, f"HTTP {code}")

    # ------------------------------------------------------------------
    # 8. Primary stops acknowledging: pause its UDP endpoint, end the
    #    grace while the original probe waits, re-probe onto the backup,
    #    resume and confirm late receipts keep the original timeout result.
    # ------------------------------------------------------------------
    announce("primary", "10.10.0.0/16", "127.0.0.1")
    code, r = call("POST", "/neighbours/primary/restart", params="grace_seconds=30")
    check("restart for switchover drill", code == 200 and r["neighbour"]["restarting"],
          f"session=v{r['neighbour']['session']}")

    code, r = call("POST", "/neighbours/primary/udp/pause")
    check("pause primary UDP endpoint", code == 200 and r["paused"] is True, r)
    eps = call("GET", "/health")[1]["udp"]["endpoints"]
    check("health shows primary endpoint paused",
          next(e for e in eps if e["name"] == "primary")["paused"] is True, eps)

    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        first_future = pool.submit(lambda: probe("10.10.4.5"))
        time.sleep(0.4)  # datagram sent; receipt wait is now pending

        code, adv = call("POST", "/clock/advance", {"seconds": 31})
        check("clock advance ends grace while probe waits",
              code == 200 and adv["expired"] and adv["expired"][0]["neighbour"] == "primary",
              f"expired={adv['expired']} clock={adv['clock']}")

        first = first_future.result()
    check("original probe keeps timeout verdict",
          first["sent"] is True and first["received"] is False and first["selected_neighbour"] == "primary",
          f"sent={first['sent']} received={first['received']} selected={first['selected_neighbour']}")

    second = probe("10.10.4.5")
    check("re-probe after grace lands on backup",
          second["sent"] and second["received"] and second["selected_neighbour"] == "backup"
          and second["received_neighbour"] == "backup",
          f"selected={second['selected_neighbour']} received_by={second['received_neighbour']}")

    call("POST", "/neighbours/primary/udp/resume")
    time.sleep(0.6)
    code, receipts = call("GET", "/receipts", params="limit=200")
    by_id = {r["probe_id"]: r for r in receipts["receipts"]}
    late = by_id.get(first["probe_id"])
    check("late original receipt visible in /receipts",
          late is not None and late["late"] is True and late["received_by"] == "primary",
          late)
    fresh = by_id.get(second["probe_id"])
    check("backup receipt is not late",
          fresh is not None and fresh["late"] is False and fresh["received_by"] == "backup",
          fresh)
    check("probe sequence numbers increase",
          second["probe_seq"] > first["probe_seq"],
          f"first_seq={first['probe_seq']} second_seq={second['probe_seq']}")

    # A normal probe after resume works again.
    p = probe("10.20.1.1")
    check("probe works normally after resume",
          p["sent"] and p["received"] and p["late"] is False,
          f"received_by={p['received_neighbour']} late={p['late']}")

    # ------------------------------------------------------------------
    # 9. Optional in-flight cap: only exercised when the server was started
    #    with PROBE_MAX_INFLIGHT > 0 (docker-compose sets one).
    # ------------------------------------------------------------------
    health = call("GET", "/health")[1]["udp"]
    cap = health.get("max_inflight", 0)
    if cap:
        # Step 8's grace expiry removed the primary's route; re-announce so
        # probes below actually select the primary path.
        announce("primary", "10.10.0.0/16", "127.0.0.1")
        call("POST", "/neighbours/primary/udp/pause")
        with concurrent.futures.ThreadPoolExecutor(max_workers=cap + 2) as pool:
            holders = [
                pool.submit(lambda: probe("10.10.4.5")) for _ in range(cap)
            ]
            time.sleep(0.4)
            code, busy = call("POST", "/probe", {"destination": "10.10.4.5"})
            check("excess probe rejected as busy before sending",
                  code == 503 and busy["reason"] == "busy" and busy["sent"] is False,
                  f"HTTP {code} {busy.get('detail')}")
            backup = probe("10.20.1.1")
            check("backup path stays open while primary slots are full",
                  backup["sent"] and backup["received_neighbour"] == "backup",
                  f"selected={backup['selected_neighbour']}")
            for fut in holders:
                fut.result()
        call("POST", "/neighbours/primary/udp/resume")
        time.sleep(0.6)
    else:
        print("[SKIP] in-flight cap checks: PROBE_MAX_INFLIGHT is 0 (unlimited)")

    print()
    if FAILURES:
        print(f"FAILED checks: {FAILURES}")
        sys.exit(1)
    print("All rehearsal checks passed.")


if __name__ == "__main__":
    main()
