"""Tests for receipt-wait fixes, UDP pause/resume and in-flight caps.

These cover the operational defect set:

* a primary neighbour that stops acknowledging probes must not pin worker
  threads (receipt waiting is asynchronous, so /clock/advance and backup
  probes keep working while probes wait);
* the primary endpoint can be paused/resumed from the HTTP API (visible in
  /docs); paused means datagrams stay queued and become *late* receipts;
* grace expiry via /clock/advance while an original probe is still waiting
  lets a re-probe of the same destination land on the backup, while the
  original probe keeps its timed-out result;
* an optional per-neighbour in-flight cap rejects excess probes with 503
  *before* sending, and a saturated primary never blocks backup probes.
"""

import asyncio
import sys
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.main import DrillApp, create_app  # noqa: E402
from app.probe import UdpProbeNetwork  # noqa: E402


class Harness:
    def __init__(self, receipt_timeout=0.15, max_inflight=0):
        self.state = DrillApp(
            network=UdpProbeNetwork(
                enabled=True, receipt_timeout=receipt_timeout, max_inflight=max_inflight
            )
        )
        self.app = create_app(self.state)
        # ASGITransport does not run lifespan events, so start/stop manually.
        self.state.start()
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=self.app), base_url="http://drill"
        )

    async def close(self):
        await self.client.aclose()
        self.state.stop()


def run(coro_factory, **kwargs):
    async def wrapper():
        h = Harness(**kwargs)
        try:
            return await coro_factory(h)
        finally:
            await h.close()

    return asyncio.run(wrapper())


async def setup_topology(h: Harness) -> None:
    r = await h.client.post(
        "/setup",
        json={
            "primary": {"name": "primary", "address": "127.0.0.1", "priority": 100, "primary": True},
            "secondary": {"name": "backup", "address": "127.0.0.2", "priority": 50},
        },
    )
    assert r.status_code == 200, r.text
    await h.client.post(
        "/neighbours/primary/announce",
        json={"prefix": "10.10.0.0/16", "next_hop": "127.0.0.1"},
    )
    await h.client.post(
        "/neighbours/backup/announce",
        json={"prefix": "10.10.0.0/16", "next_hop": "127.0.0.2"},
    )
    await h.client.post(
        "/neighbours/backup/announce",
        json={"prefix": "10.20.0.0/16", "next_hop": "127.0.0.2"},
    )


def find_receipt(receipts, probe_id):
    return next((r for r in receipts if r["probe_id"] == probe_id), None)


# ---------------------------------------------------------------------------
# Pause / resume and late receipts
# ---------------------------------------------------------------------------


def test_pause_makes_probe_timeout_and_resume_records_late_receipt():
    async def scenario(h):
        await setup_topology(h)
        r = await h.client.post("/neighbours/primary/udp/pause")
        assert r.status_code == 200 and r.json()["paused"] is True
        health = (await h.client.get("/health")).json()["udp"]
        assert next(e for e in health["endpoints"] if e["name"] == "primary")["paused"] is True
        summary = (await h.client.get("/neighbours")).json()["neighbours"]
        assert next(n for n in summary if n["name"] == "primary")["udp_paused"] is True

        p = (await h.client.post("/probe", json={"destination": "10.10.4.5"})).json()
        assert p["sent"] is True and p["received"] is False
        assert p["selected_neighbour"] == "primary"
        assert "no receipt observed" in p["udp"]["error"]
        # Nothing has been consumed while paused.
        receipts = (await h.client.get("/receipts")).json()["receipts"]
        assert find_receipt(receipts, p["probe_id"]) is None

        r = await h.client.post("/neighbours/primary/udp/resume")
        assert r.status_code == 200 and r.json()["paused"] is False
        # The receiver thread drains the buffered datagram shortly after resume.
        await asyncio.sleep(0.35)
        receipts = (await h.client.get("/receipts")).json()["receipts"]
        late = find_receipt(receipts, p["probe_id"])
        assert late is not None
        assert late["late"] is True and late["received_by"] == "primary"
        assert late["probe_seq"] == p["probe_seq"]

        # The original timed-out result stays timed out; new probes are normal.
        p2 = (await h.client.post("/probe", json={"destination": "10.10.4.5"})).json()
        assert p2["received"] is True and p2["late"] is False
        assert p2["received_neighbour"] == "primary"
        assert p2["probe_seq"] > p["probe_seq"]

    run(scenario)


def test_pause_unknown_neighbour_is_404():
    async def scenario(h):
        await setup_topology(h)
        r = await h.client.post("/neighbours/ghost/udp/pause")
        assert r.status_code == 404
        r = await h.client.post("/neighbours/ghost/udp/resume")
        assert r.status_code == 404

    run(scenario)


# ---------------------------------------------------------------------------
# Switchover: clock advance while the original probe is still waiting
# ---------------------------------------------------------------------------


def test_switchover_while_original_probe_waits_then_backup_receives():
    async def scenario(h):
        await setup_topology(h)
        # Both neighbours announce the same prefix; the primary wins by priority.
        r = await h.client.post(
            "/neighbours/primary/restart", params={"grace_seconds": 30}
        )
        assert r.status_code == 200
        await h.client.post("/neighbours/primary/udp/pause")

        # Fire the first probe but do not await its receipt yet.
        first = asyncio.create_task(
            h.client.post("/probe", json={"destination": "10.10.4.5"})
        )
        await asyncio.sleep(0.05)  # let the datagram be sent and go pending

        # End the grace period while the original probe is still waiting.
        adv = (await h.client.post("/clock/advance", json={"seconds": 31})).json()
        assert adv["expired"][0]["neighbour"] == "primary"
        assert adv["expired"][0]["withdrawn"] == ["10.10.0.0/16"]

        first_body = (await first).json()
        # The original probe keeps its own verdict: sent, but no receipt.
        assert first_body["sent"] is True
        assert first_body["received"] is False
        assert first_body["selected_neighbour"] == "primary"
        assert first_body["used_stale_route"] is True

        # Re-probe the same destination: the stale route is gone, backup gets it.
        second = (await h.client.post("/probe", json={"destination": "10.10.4.5"})).json()
        assert second["sent"] is True and second["received"] is True
        assert second["selected_neighbour"] == "backup"
        assert second["received_neighbour"] == "backup"
        assert second["used_stale_route"] is False

        # Resume the primary: the original datagram appears as a late receipt;
        # the original probe's timeout result is unchanged.
        await h.client.post("/neighbours/primary/udp/resume")
        await asyncio.sleep(0.35)
        receipts = (await h.client.get("/receipts")).json()["receipts"]
        late = find_receipt(receipts, first_body["probe_id"])
        assert late is not None and late["late"] is True and late["received_by"] == "primary"
        fresh = find_receipt(receipts, second["probe_id"])
        assert fresh is not None and fresh["late"] is False and fresh["received_by"] == "backup"

    run(scenario)


# ---------------------------------------------------------------------------
# Per-neighbour in-flight cap
# ---------------------------------------------------------------------------


def test_inflight_cap_busy_before_send_but_backup_path_open():
    async def scenario(h):
        h.state.network.max_inflight = 1  # simulate PROBE_MAX_INFLIGHT=1
        await setup_topology(h)
        await h.client.post("/neighbours/primary/udp/pause")
        sent_before = h.state.network.sent_count

        holder = asyncio.create_task(
            h.client.post("/probe", json={"destination": "10.10.4.5"})
        )
        await asyncio.sleep(0.05)  # first probe occupies the single primary slot

        busy = await h.client.post("/probe", json={"destination": "10.10.4.5"})
        assert busy.status_code == 503
        body = busy.json()
        assert body["reason"] == "busy" and body["sent"] is False
        assert body["max_inflight"] == 1
        # Rejected before sending: no datagram left the host.
        assert h.state.network.sent_count == sent_before + 1

        # The backup has its own slot pool and is fully reachable.
        backup_probe = (
            await h.client.post("/probe", json={"destination": "10.20.7.7"})
        ).json()
        assert backup_probe["sent"] is True and backup_probe["received_neighbour"] == "backup"

        first = (await holder).json()
        assert first["sent"] is True and first["received"] is False
        # Slot released after the wait ended: a new primary probe is admitted.
        await h.client.post("/neighbours/primary/udp/resume")
        await asyncio.sleep(0.35)
        again = (await h.client.post("/probe", json={"destination": "10.10.4.5"})).json()
        assert again["sent"] is True and again["received"] is True

    run(scenario)


def test_zero_cap_means_unlimited():
    async def scenario(h):
        assert h.state.network.max_inflight == 0
        await setup_topology(h)
        await h.client.post("/neighbours/primary/udp/pause")
        tasks = [
            asyncio.create_task(
                h.client.post("/probe", json={"destination": "10.10.4.5"})
            )
            for _ in range(10)
        ]
        results = [await t for t in tasks]
        assert all(r.status_code == 200 for r in results)
        assert all(r.json()["sent"] is True for r in results)
        await h.client.post("/neighbours/primary/udp/resume")

    run(scenario)


# ---------------------------------------------------------------------------
# A batch of waiting probes must not stall the drill clock
# ---------------------------------------------------------------------------


def test_batch_of_waiting_probes_does_not_block_clock_advance():
    async def scenario(h):
        await setup_topology(h)
        await h.client.post("/neighbours/primary/udp/pause")
        batch = asyncio.gather(
            *[
                h.client.post("/probe", json={"destination": "10.10.4.5"})
                for _ in range(40)
            ]
        )
        await asyncio.sleep(0.05)  # all 40 datagrams sent, all awaiting receipts

        loop = asyncio.get_running_loop()
        started = loop.time()
        adv = await h.client.post("/clock/advance", json={"seconds": 12})
        elapsed = loop.time() - started
        assert adv.status_code == 200
        assert adv.json()["clock"] == 12
        # With synchronous receipt waits this would queue behind 40 blocked
        # worker threads; the asynchronous fix answers essentially immediately.
        assert elapsed < 0.5, f"clock advance stalled for {elapsed:.3f}s"

        results = [r.json() for r in await batch]
        assert len(results) == 40
        assert all(r["sent"] is True and r["received"] is False for r in results)
        assert len({r["probe_id"] for r in results}) == 40

        # After resume every datagram is found in /receipts, judged on its own id.
        await h.client.post("/neighbours/primary/udp/resume")
        await asyncio.sleep(0.5)
        receipts = (await h.client.get("/receipts", params={"limit": 200})).json()["receipts"]
        by_id = {r["probe_id"]: r for r in receipts}
        for r in results:
            record = by_id[r["probe_id"]]
            assert record["late"] is True and record["received_by"] == "primary"

    run(scenario)


def test_normal_receipts_carry_sequence_and_are_not_late():
    async def scenario(h):
        await setup_topology(h)
        p1 = (await h.client.post("/probe", json={"destination": "10.10.4.5"})).json()
        p2 = (await h.client.post("/probe", json={"destination": "10.20.1.1"})).json()
        assert p1["probe_seq"] == 1 and p2["probe_seq"] == 2
        receipts = (await h.client.get("/receipts")).json()["receipts"]
        r1 = find_receipt(receipts, p1["probe_id"])
        r2 = find_receipt(receipts, p2["probe_id"])
        assert r1["probe_seq"] == 1 and r1["late"] is False
        assert r2["probe_seq"] == 2 and r2["late"] is False
        assert r1["received_by"] == "primary" and r2["received_by"] == "backup"

    run(scenario)
