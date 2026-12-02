"""Local UDP probe transport for the drill.

Simulating distinct real BGP neighbours with their real addresses is not
possible inside one container, so the drill maps each *configured neighbour
address* onto a real UDP receiver:

* an endpoint is created for each neighbour address;
* when that address is an address assigned to a local interface (loopback
  addresses such as ``127.0.0.1``/``127.0.0.2`` are), the endpoint binds to
  that address and the probe is sent to ``<next hop>:<endpoint port>``.  The
  datagram really travels to the selected next hop and "received by" is
  established by the endpoint that physically received it;
* when the address is not assigned locally (the common ``10.0.0.1`` case),
  there is no local route to it, so the endpoint binds loopback and the probe
  is sent to that endpoint.  The probe reports ``udp_mode`` so the fallback
  is never mistaken for true next-hop delivery.

In both modes the datagram carries the probe id, probe sequence number,
destination, prefix and routed next hop, so the receipt can be compared with
the routing decision.

Concurrency notes
-----------------
A probe whose neighbour endpoint has been paused (or whose receipt is simply
slow) must not pin a worker thread: receipt waiting is driven by
``asyncio`` futures resolved from the receiver threads via
``call_soon_threadsafe``.  Each probe keeps its own probe id and its own
receipt deadline, so a datagram that arrives after the wait timed out is
recorded as a *late* receipt (visible in ``GET /receipts``) without changing
the original timed-out probe result.  An optional per-neighbour in-flight
cap (``max_inflight``; ``0`` means unlimited) rejects excess probes with a
busy result **before** any datagram is sent; the cap is counted per
neighbour, so a full primary path never blocks backup probes.
"""

from __future__ import annotations

import asyncio
import json
import socket
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from typing import Callable, Deque, Dict, List, Optional, Tuple

LOOPBACK = "127.0.0.1"

# Keep at most this many timed-out probe ids around for late-receipt marking.
_TIMED_OUT_HISTORY = 1000


def _is_local_address(ip: str) -> bool:
    """True only when ``ip`` is an address assigned to a local interface."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        # Binding to a non-local address fails with EADDRNOTAVAIL; this is a
        # reliable (if slightly unusual) interface-address test.
        sock.bind((ip, 0))
        return True
    except OSError:
        return False
    finally:
        sock.close()


@dataclass
class Endpoint:
    """A loopback UDP receiver standing in for one neighbour."""

    name: str
    address: str
    port: int = 0
    bind_address: str = LOOPBACK
    _sock: Optional[socket.socket] = field(default=None, repr=False)
    _thread: Optional[threading.Thread] = field(default=None, repr=False)
    _stop: threading.Event = field(default_factory=threading.Event, repr=False)
    # When cleared, the receiver loop stops reading datagrams.  Already
    # delivered datagrams stay queued in the socket's receive buffer and are
    # read once reading is resumed, so pausing models a neighbour that is
    # alive on the wire but not acknowledging probes.
    _can_read: threading.Event = field(default_factory=threading.Event, repr=False)
    paused: bool = False
    # Datagrams grabbed by a blocking recvfrom() in the race window between a
    # pause() call and the loop noticing it are parked here until resume, so
    # that "paused" never lets a receipt through regardless of thread timing.
    _paused_queue: List[Tuple[bytes, tuple]] = field(default_factory=list, repr=False)
    received_count: int = 0
    last_payload: Optional[dict] = None

    def start(self, on_receipt: Callable[["Endpoint", dict, tuple], None]) -> "Endpoint":
        self._can_read.set()
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        # Bind on the neighbour's own address when it is a local interface
        # address, so a probe sent to the real next hop lands here; otherwise
        # bind loopback and the sender uses the loopback fallback.
        if _is_local_address(self.address):
            sock.bind((self.address, 0))
            self.bind_address = self.address
        else:
            sock.bind((LOOPBACK, 0))
            self.bind_address = LOOPBACK
        sock.settimeout(0.2)
        self._sock = sock
        self.port = sock.getsockname()[1]
        self._thread = threading.Thread(
            target=self._loop, args=(on_receipt,), name=f"udp-{self.name}", daemon=True
        )
        self._thread.start()
        return self

    def pause(self) -> None:
        """Stop reading probe datagrams; they remain queued until resume."""
        self.paused = True
        self._can_read.clear()

    def resume(self) -> None:
        """Resume reading; buffered datagrams are processed and marked late."""
        self.paused = False
        self._can_read.set()

    def _loop(self, on_receipt: Callable[["Endpoint", dict, tuple], None]) -> None:
        sock = self._sock
        assert sock is not None
        while not self._stop.is_set():
            # Replay datagrams parked while paused before reading new ones.
            while self._paused_queue and not self._stop.is_set():
                data, addr = self._paused_queue.pop(0)
                if self.paused:  # paused again before we drained it
                    self._paused_queue.append((data, addr))
                    break
                self._handle(on_receipt, data, addr)
            # While paused, do not touch the socket: datagrams accumulate in
            # the kernel receive buffer instead of being consumed.
            if not self._can_read.wait(timeout=0.2):
                continue
            if self.paused:
                continue
            try:
                data, addr = sock.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                break
            # Race guard: pause() may have landed while we were blocked in
            # recvfrom(). Park the datagram and keep it unobserved until
            # reading is resumed.
            if self.paused:
                self._paused_queue.append((data, addr))
                continue
            self._handle(on_receipt, data, addr)
        # Deliver anything still parked when the endpoint is being shut down.
        for data, addr in list(self._paused_queue):
            self._handle(on_receipt, data, addr)

    def _handle(self, on_receipt: Callable[["Endpoint", dict, tuple], None], data: bytes, addr: tuple) -> None:
        try:
            payload = json.loads(data.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return
        if not isinstance(payload, dict) or not payload.get("probe_id"):
            return
        self.received_count += 1
        self.last_payload = payload
        on_receipt(self, payload, addr)

    def stop(self) -> None:
        self._stop.set()
        self._can_read.set()  # wake a paused loop so it can exit
        sock = self._sock
        self._sock = None
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass
        if self._thread is not None:
            self._thread.join(timeout=1.0)
            self._thread = None


class UdpProbeNetwork:
    """One loopback UDP endpoint per neighbour address plus the probe sender."""

    def __init__(
        self,
        enabled: bool = True,
        receipt_timeout: float = 0.25,
        max_inflight: int = 0,
    ) -> None:
        self.enabled = enabled
        self.receipt_timeout = float(receipt_timeout)
        # Per-neighbour cap on simultaneously in-flight probes; 0 = unlimited.
        self.max_inflight = max(0, int(max_inflight))
        self.endpoints: Dict[str, Endpoint] = {}  # keyed by neighbour address
        self.receipts: List[dict] = []
        self.sent_count = 0
        self.errors: List[str] = []
        self._lock = threading.Lock()
        # probe_id -> (event loop, future) for probes currently awaiting a
        # receipt.  Receiver threads resolve the future via call_soon_threadsafe.
        self._pending: Dict[str, Tuple[asyncio.AbstractEventLoop, "asyncio.Future[dict]"]] = {}
        # Probe ids whose wait already timed out; a later receipt is "late".
        self._timed_out: Deque[str] = deque(maxlen=_TIMED_OUT_HISTORY)
        # Neighbour name -> address, so a probe can find the right endpoint.
        self.addresses: Dict[str, str] = {}
        # Per-neighbour count of probes currently in flight.
        self._inflight: Dict[str, int] = {}
        self._probe_seq = 0

    # -- endpoints ---------------------------------------------------------

    def register(self, name: str, address: str) -> Optional[Endpoint]:
        """Create (once) the endpoint that represents neighbour *address*."""
        if not self.enabled:
            return None
        previous = self.addresses.get(name)
        self.addresses[name] = address
        with self._lock:
            existing = self.endpoints.get(address)
            if existing is not None:
                if existing.name != name:
                    self.errors.append(
                        f"neighbour {name!r} reuses address {address}, already owned by "
                        f"{existing.name!r}; probes will be attributed to {existing.name!r}"
                    )
                return existing
            ep = Endpoint(name=name, address=address)
            try:
                ep.start(self._on_receipt)
            except OSError as exc:  # pragma: no cover - environment dependent
                self.errors.append(f"endpoint for {name!r} failed: {exc}")
                return None
            self.endpoints[address] = ep
            # If this neighbour changed address, retire the endpoint it used
            # to own so stale receivers do not linger and mis-attribute.
            if previous and previous != address:
                old = self.endpoints.pop(previous, None)
                if old is not None and old.name == name:
                    old.stop()
            return ep

    def endpoint_for(self, neighbour: str) -> Optional[Endpoint]:
        address = self.addresses.get(neighbour)
        return self.endpoints.get(address) if address else None

    def pause(self, neighbour: str) -> Optional[Endpoint]:
        """Pause the endpoint representing *neighbour* (datagrams stay queued)."""
        ep = self.endpoint_for(neighbour)
        if ep is not None:
            ep.pause()
        return ep

    def resume(self, neighbour: str) -> Optional[Endpoint]:
        """Resume the endpoint representing *neighbour*."""
        ep = self.endpoint_for(neighbour)
        if ep is not None:
            ep.resume()
        return ep

    # -- in-flight concurrency cap ----------------------------------------

    def try_acquire_slot(self, neighbour: str) -> bool:
        """Reserve an in-flight slot for *neighbour* without blocking.

        Returns ``False`` (and sends nothing) when the per-neighbour cap is
        already reached.  Each neighbour has its own pool of slots, so a full
        primary path can never starve the backup path.
        """
        with self._lock:
            current = self._inflight.get(neighbour, 0)
            if self.max_inflight and current >= self.max_inflight:
                return False
            self._inflight[neighbour] = current + 1
            return True

    def release_slot(self, neighbour: str) -> None:
        with self._lock:
            current = self._inflight.get(neighbour, 0)
            if current <= 1:
                self._inflight.pop(neighbour, None)
            else:
                self._inflight[neighbour] = current - 1

    def _on_receipt(self, ep: Endpoint, payload: dict, addr: tuple) -> None:
        probe_id = str(payload.get("probe_id"))
        with self._lock:
            late = probe_id in self._timed_out
            if late:
                self._timed_out.remove(probe_id)
            record = {
                "probe_id": probe_id,
                "probe_seq": payload.get("probe_seq"),
                "received_by": ep.name,
                "neighbour_address": ep.address,
                "declared_next_hop": payload.get("next_hop"),
                "destination": payload.get("destination"),
                "prefix": payload.get("prefix"),
                "source_address": addr[0],
                "source_port": addr[1],
                "late": late,
            }
            self.receipts.append(record)
            if len(self.receipts) > 500:
                del self.receipts[:-400]
            waiter = self._pending.pop(probe_id, None)
        if waiter is not None:
            loop, future = waiter
            # We are on a receiver thread; hand the result back to the loop.
            loop.call_soon_threadsafe(self._resolve, future, record)

    @staticmethod
    def _resolve(future: "asyncio.Future[dict]", record: dict) -> None:
        if not future.done():
            future.set_result(record)

    @staticmethod
    def _send_datagram(data: bytes, dest_addr: str, dest_port: int) -> None:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sender:
            sender.settimeout(0.1)
            sender.sendto(data, (dest_addr, dest_port))

    # -- probe send --------------------------------------------------------

    async def send(
        self,
        *,
        neighbour: str,
        destination: str,
        next_hop: str,
        prefix: str,
    ) -> dict:
        with self._lock:
            self._probe_seq += 1
            probe_seq = self._probe_seq
        probe_id = uuid.uuid4().hex
        ep = self.endpoint_for(neighbour)
        target_port = ep.port if ep is not None else None
        # A real BGP next hop would be the routed address.  Locally we can only
        # deliver to a UDP socket that is actually bound somewhere, so the
        # receiver is the neighbour's endpoint.  When the endpoint is bound to
        # a locally-assigned address (e.g. a loopback representative) the
        # probe goes to that address, which is the faithful case; otherwise it
        # falls back to loopback and says so via ``mode``.
        if ep is not None and ep.bind_address != LOOPBACK and _is_local_address(ep.bind_address):
            dest_addr, dest_port, mode = ep.bind_address, target_port, "next-hop (local address)"
        else:
            dest_addr, dest_port, mode = LOOPBACK, target_port, "loopback endpoint"
        report = {
            "probe_id": probe_id,
            "probe_seq": probe_seq,
            "neighbour": neighbour,
            "next_hop": next_hop,
            "endpoint": f"{ep.bind_address}:{target_port}" if target_port and ep else None,
            "target": f"{dest_addr}:{dest_port}" if dest_port else None,
            "mode": mode,
            "next_hop_is_local": _is_local_address(next_hop),
            "next_hop_matches_receiver": next_hop == dest_addr,
            "sent": False,
            "received": False,
            "received_by": None,
            "late": False,
            "busy": False,
            "next_hop_of_packet": next_hop,
            "latency_ms": None,
            "error": None,
        }
        if not self.enabled:
            report["error"] = "UDP probing disabled by configuration"
            return report
        if not target_port:
            report["error"] = f"no UDP endpoint registered for neighbour {neighbour!r}"
            return report

        # Concurrency cap is enforced *before* any datagram is sent.
        if not self.try_acquire_slot(neighbour):
            report["busy"] = True
            report["error"] = (
                f"neighbour {neighbour!r} is busy: in-flight probe limit "
                f"({self.max_inflight}) reached; retry later"
            )
            return report

        try:
            payload = {
                "probe_id": probe_id,
                "probe_seq": probe_seq,
                "neighbour": neighbour,
                "destination": destination,
                "next_hop": next_hop,
                "prefix": prefix,
            }
            data = json.dumps(payload, separators=(",", ":")).encode("utf-8")
            loop = asyncio.get_running_loop()
            future = loop.create_future()
            with self._lock:
                self._pending[probe_id] = (loop, future)

            started = time.monotonic()
            try:
                await asyncio.to_thread(self._send_datagram, data, dest_addr, dest_port)
                self.sent_count += 1
                report["sent"] = True
                report["sent_bytes"] = len(data)
            except OSError as exc:
                with self._lock:
                    self._pending.pop(probe_id, None)
                report["error"] = f"udp send to {dest_addr}:{dest_port} failed: {exc}"

            if report["sent"]:
                # Each probe waits on its own future with its own deadline;
                # the event loop (and other probes / clock advances) keep
                # running while we wait.
                try:
                    record = await asyncio.wait_for(future, timeout=self.receipt_timeout)
                except asyncio.TimeoutError:
                    with self._lock:
                        self._pending.pop(probe_id, None)
                        self._timed_out.append(probe_id)
                    report["error"] = (
                        f"datagram sent to {dest_addr}:{dest_port} but no receipt observed "
                        f"within {self.receipt_timeout:g}s"
                    )
                else:
                    report.update(
                        received=True,
                        received_by=record["received_by"],
                        late=bool(record.get("late")),
                        latency_ms=round((time.monotonic() - started) * 1000, 3),
                    )
            return report
        finally:
            self.release_slot(neighbour)

    # -- bookkeeping -------------------------------------------------------

    def status(self) -> dict:
        with self._lock:
            inflight = dict(self._inflight)
        return {
            "enabled": self.enabled,
            "receipt_timeout": self.receipt_timeout,
            "max_inflight": self.max_inflight,
            "inflight": inflight,
            "endpoints": [
                {
                    "name": ep.name,
                    "neighbour_address": ep.address,
                    "address": f"{ep.bind_address}:{ep.port}",
                    "paused": ep.paused,
                    "received_count": ep.received_count,
                }
                for ep in self.endpoints.values()
            ],
            "sent_count": self.sent_count,
            "receipt_count": len(self.receipts),
            "errors": self.errors,
        }

    def recent_receipts(self, limit: int = 50) -> dict:
        return {
            "endpoints": [
                {
                    "name": ep.name,
                    "neighbour_address": ep.address,
                    "address": f"{ep.bind_address}:{ep.port}",
                    "paused": ep.paused,
                    "received_count": ep.received_count,
                }
                for ep in self.endpoints.values()
            ],
            "receipts": self.receipts[-limit:],
        }

    def stop(self) -> None:
        for ep in self.endpoints.values():
            ep.stop()
        self.endpoints.clear()
        self.addresses.clear()
        with self._lock:
            self._pending.clear()
            self._inflight.clear()
