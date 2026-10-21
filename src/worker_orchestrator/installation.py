"""Install a creator-issued worker configuration, then auto-connect on agent start."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path


def load_installation(path: str) -> dict:
    value = json.loads(Path(path).read_text())
    if not isinstance(value, dict) or not value.get("credential") or not (value.get("worker") or {}).get("workerId"):
        raise ValueError("invalid_worker_installation")
    return value


def main():
    parser = argparse.ArgumentParser(description="Store a Cloud-issued ML worker installation securely")
    parser.add_argument("--source", required=True, help="Downloaded enrollment JSON (contains the worker credential)")
    parser.add_argument("--target", required=True, help="Persistent configuration file mounted into the worker")
    args = parser.parse_args()
    value = load_installation(args.source)
    target = Path(args.target)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as stream:
        json.dump(value, stream)
    print("Worker configuration installed. Start the container with WORKER_INSTALLATION_FILE and WORKER_CLOUD_GATEWAY_URL.")


if __name__ == "__main__":
    main()
