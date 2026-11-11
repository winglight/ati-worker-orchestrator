"""Root-only shared transport between one Connector and credential-free executors."""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
from pathlib import Path

from .local_connector import atomic_json

PULSE_TTL = 10
WATCHDOG_TTL = 2


def task_key(task):
    return hashlib.sha256(
        json.dumps([task["taskId"], task["attempt"], task["leaseId"]]).encode()
    ).hexdigest()


def prepare_pool(root):
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    root.chmod(0o700)
    for name in ("queued", "running", "results", "leases", "workers", "cancelled"):
        (root / name).mkdir(exist_ok=True, mode=0o700)
        (root / name).chmod(0o700)
    return root


def live_capacity(root, ceiling, *, now=None):
    now = time.time() if now is None else now
    count = 0
    for path in (Path(root) / "workers").glob("*.json"):
        try:
            value = json.loads(path.read_text())
            if 0 <= now - float(value["seenAt"]) < PULSE_TTL:
                count += 1
        except (OSError, ValueError, KeyError, TypeError):
            pass
    return min(ceiling, count)


async def dispatch(root, task):
    """Wait for one attempt's receipt; never dispatch the same lease twice."""
    root = prepare_pool(root)
    key = task_key(task)
    lease = root / "leases" / (key + ".json")
    result_path = root / "results" / (key + ".json")
    queued = root / "queued" / (key + ".json")
    running = root / "running" / (key + ".json")
    # A restart uses a new server lease. Existing entries for this same lease
    # are evidence of uncertain dispatch and must not be overwritten/re-executed.
    if not any(p.exists() for p in (queued, running, result_path)):
        atomic_json(
            queued,
            {
                k: task[k]
                for k in (
                    "taskId",
                    "attempt",
                    "leaseId",
                    "leaseExpiresAt",
                    "kind",
                    "packet",
                    "packetHash",
                )
            },
        )
    started = time.time()
    try:
        while True:
            if result_path.exists():
                receipt = json.loads(result_path.read_text())
                if receipt.get("leaseId") != task["leaseId"]:
                    raise RuntimeError("LOCAL_POOL_RECEIPT_FENCED")
                if receipt.get("error"):
                    raise RuntimeError(receipt["error"])
                return receipt["result"]
            if time.time() - started > 30 and not live_capacity(root, 32):
                raise RuntimeError("LOCAL_POOL_EXECUTORS_UNAVAILABLE")
            if queued.exists() and time.time() - started > 60:
                raise RuntimeError("LOCAL_POOL_DISPATCH_TIMEOUT")
            # A lost executor cannot leave a task renewed forever while other
            # healthy executors keep the pool alive.
            if running.exists():
                try:
                    owner = json.loads(running.read_text()).get("executorId")
                except (OSError, ValueError):
                    owner = None
                if owner:
                    try:
                        seen = json.loads((root / "workers" / (owner + ".json")).read_text())[
                            "seenAt"
                        ]
                    except (OSError, ValueError, KeyError):
                        seen = 0
                    if time.time() - seen >= PULSE_TTL:
                        raise RuntimeError("LOCAL_POOL_EXECUTOR_LOST")
            await asyncio.sleep(0.1)
    finally:
        # Revocation precedes releasing Connector capacity. Executor mirrors
        # expire within two seconds even if its supervisor disappears.
        atomic_json(root / "cancelled" / (key + ".json"), {"cancelledAt": time.time()})
        atomic_json(lease, {"deadline": 0, "researchPermit": None})
        if not result_path.exists() and running.exists():
            deadline = time.monotonic() + WATCHDOG_TTL + 1
            while not result_path.exists() and time.monotonic() < deadline:
                await asyncio.sleep(0.1)
        # Keep receipt and claimed marker as durable dedupe evidence. Old jobs
        # without a current lease are never executed by a replacement worker.
        queued.unlink(missing_ok=True)


def acknowledge(root, lease_id):
    """Remove transport scratch only after Cloud has acknowledged the receipt."""
    root = Path(root)
    for path in (root / "results").glob("*.json"):
        try:
            if json.loads(path.read_text()).get("leaseId") != lease_id:
                continue
        except (OSError, ValueError):
            continue
        for name in ("queued", "running", "results", "leases", "cancelled"):
            (root / name / path.name).unlink(missing_ok=True)
