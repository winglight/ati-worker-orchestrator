"""One task per executor container, no Cloud identity and no Docker socket."""

from __future__ import annotations

import argparse
import asyncio
import fcntl
import hashlib
import json
import os
import secrets
import shutil
import signal
import sys
import time
from pathlib import Path

from .local_connector import Connector, atomic_json
from .local_pool import WATCHDOG_TTL, prepare_pool


class PoolExecutor:
    # Reuse process-group cleanup and privilege separation, not Connector
    # initialization: executors never load/create a Cloud device identity.
    supervise = Connector.supervise

    def __init__(self, root, work_root):
        if os.geteuid() != 0:
            raise RuntimeError("LOCAL_POOL_EXECUTOR_REQUIRES_ROOT_SUPERVISOR")
        self.root = prepare_pool(root)
        self.task_root = Path(work_root)
        self.task_root.mkdir(parents=True, exist_ok=True, mode=0o755)
        (self.task_root / ".leases").mkdir(exist_ok=True, mode=0o755)
        self.executor_id = secrets.token_hex(16)
        self.current = None

    def lease_file(self, task):
        return self.task_root / ".leases" / (task["_poolKey"] + ".json")

    def pulse(self):
        atomic_json(
            self.root / "workers" / (self.executor_id + ".json"),
            {
                "seenAt": time.time(),
                "task": self.current,
            },
        )

    async def presence(self):
        while True:
            self.pulse()
            await asyncio.sleep(1)

    def claim(self):
        for path in sorted((self.root / "queued").glob("*.json")):
            key = path.stem
            if len(key) != 64 or any(c not in "0123456789abcdef" for c in key):
                continue
            target = self.root / "running" / path.name
            # O_EXCL claim inode prevents two executors (or redelivery) from
            # ever executing the same lease, including after a supervisor crash.
            try:
                fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            except FileExistsError:
                continue
            with os.fdopen(fd, "w") as handle:
                json.dump({"executorId": self.executor_id}, handle)
            try:
                task = json.loads(path.read_text())
                path.unlink()
                task["_poolKey"] = key
                return task
            except (OSError, ValueError):
                # Malformed transport stays fenced; never retry execution.
                continue
        return None

    def mirror_lease(self, task):
        if (self.root / "cancelled" / (task["_poolKey"] + ".json")).exists():
            raise RuntimeError("LOCAL_POOL_TASK_CANCELLED")
        value = json.loads((self.root / "leases" / (task["_poolKey"] + ".json")).read_text())
        deadline = min(float(value["deadline"]), time.time() + WATCHDOG_TTL)
        permit = value.get("researchPermit")
        if permit:
            deadline = min(deadline, float(permit["validUntil"]))
        atomic_json(
            self.lease_file(task), {"deadline": deadline, "researchPermit": permit}, mode=0o644
        )
        if deadline <= time.time():
            raise RuntimeError("LOCAL_POOL_LEASE_EXPIRED")

    async def watch_lease(self, task, execution):
        try:
            while not execution.done():
                self.mirror_lease(task)
                await asyncio.sleep(0.1)
        except (OSError, ValueError, KeyError, RuntimeError):
            execution.cancel()
            raise RuntimeError("LOCAL_POOL_LEASE_LOST") from None

    async def execute(self, task):
        if task.get("kind") not in {"BACKTEST", "SIMULATION", "MONTE_CARLO", "RESEARCH_COMPUTE"}:
            raise ValueError("LOCAL_POOL_INVALID_TASK_KIND")
        packet = task["packet"]
        digest = hashlib.sha256(
            json.dumps(packet, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
        ).hexdigest()
        if digest != task.get("packetHash"):
            raise ValueError("LOCAL_PACKET_CHECKSUM_MISMATCH")
        if packet.get("dataChunks"):
            raise ValueError("LOCAL_MARKET_DATA_RETRY_REQUIRED")
        directory = self.task_root / task["_poolKey"]
        directory.mkdir(mode=0o700, exist_ok=True)
        self.mirror_lease(task)
        atomic_json(directory / "packet.json", packet)
        await self.supervise(
            task,
            [
                sys.executable,
                "-m",
                "strategy_studio_service.local_native_worker",
                str(directory / "packet.json"),
                str(directory / "bars.sqlite3"),
                str(directory / "result.json"),
                str(self.lease_file(task)),
            ],
            directory,
        )
        return json.loads((directory / "result.json").read_text())

    async def handle(self, task):
        result, error = None, None
        execution = asyncio.create_task(self.execute(task))
        watcher = asyncio.create_task(self.watch_lease(task, execution))
        try:
            finished, _ = await asyncio.wait(
                {execution, watcher}, return_when=asyncio.FIRST_COMPLETED
            )
            if watcher in finished:
                await watcher
            result = await execution
        except Exception as exc:
            error = str(exc)[:2000]
        except asyncio.CancelledError:
            error = "LOCAL_POOL_EXECUTOR_STOPPED"
            raise
        finally:
            watcher.cancel()
            if not execution.done() and not execution.cancelling():
                execution.cancel()
            await asyncio.gather(watcher, execution, return_exceptions=True)
            # Receipt appears only after its process group is fully reaped.
            atomic_json(
                self.root / "results" / (task["_poolKey"] + ".json"),
                {
                    "leaseId": task["leaseId"],
                    "result": result,
                    "error": error,
                },
            )
            shutil.rmtree(self.task_root / task["_poolKey"], ignore_errors=True)
            self.lease_file(task).unlink(missing_ok=True)

    async def run(self):
        with (self.task_root / ".executor.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            presence = asyncio.create_task(self.presence())
            try:
                while True:
                    task = self.claim()
                    if task is None:
                        await asyncio.sleep(0.2)
                        continue
                    self.current = task["_poolKey"]
                    self.pulse()
                    try:
                        await self.handle(task)
                    finally:
                        self.current = None
            finally:
                presence.cancel()
                await asyncio.gather(presence, return_exceptions=True)
                (self.root / "workers" / (self.executor_id + ".json")).unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--pool-root", required=True)
    parser.add_argument(
        "--work-root", default=os.environ.get("ATI_RESEARCH_TASK_ROOT", "/tmp/ati-pool-tasks")
    )
    args = parser.parse_args()

    async def invoke():
        running = asyncio.current_task()
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, running.cancel)
        await PoolExecutor(args.pool_root, args.work_root).run()

    asyncio.run(invoke())


if __name__ == "__main__":
    main()
