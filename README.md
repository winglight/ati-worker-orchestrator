# ATI Worker Orchestrator

Generic task placement, workers, leases and durable task events, with local
connector and Agent adapters. Broker and provider credentials remain with their
own execution environments.

Requires Python 3.11+. Install development dependencies with `python -m pip
install -e ".[test]"`, then run `python -m pytest`. The control API is intended
for trusted callers on an isolated network and must not be exposed publicly.
