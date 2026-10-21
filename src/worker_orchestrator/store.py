from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable
from pathlib import Path
from threading import RLock
from typing import Any


class SqliteStore:
    def __init__(self, path: str) -> None:
        self.path = path
        self._lock = RLock()
        self._event_listener: Callable[[list[int]], None] | None = None
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as connection:
            connection.executescript(
                """
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS entities (
                  entity_type TEXT NOT NULL,
                  entity_id TEXT NOT NULL,
                  payload_json TEXT NOT NULL,
                  updated_at TEXT NOT NULL,
                  PRIMARY KEY (entity_type, entity_id)
                );
                CREATE TABLE IF NOT EXISTS idempotency (
                  upstream_service TEXT NOT NULL,
                  idempotency_key TEXT NOT NULL,
                  task_id TEXT NOT NULL,
                  PRIMARY KEY (upstream_service, idempotency_key)
                );
                CREATE TABLE IF NOT EXISTS events (
                  event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                  upstream_service TEXT NOT NULL,
                  event_type TEXT NOT NULL,
                  subject_id TEXT NOT NULL,
                  payload_json TEXT NOT NULL,
                  created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS task_logs (
                  sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                  task_id TEXT NOT NULL,
                  stream TEXT NOT NULL,
                  message TEXT NOT NULL,
                  created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_task_logs_task_sequence
                  ON task_logs(task_id, sequence);
                CREATE TABLE IF NOT EXISTS task_log_state (
                  task_id TEXT PRIMARY KEY,
                  truncated INTEGER NOT NULL DEFAULT 0
                );
                """
            )

    def set_event_listener(self, listener: Callable[[list[int]], None] | None) -> None:
        """Install a best-effort notification hook for committed events."""

        self._event_listener = listener

    def _notify_events(self, event_ids: list[int]) -> None:
        if self._event_listener is not None and event_ids:
            self._event_listener(event_ids)

    def append_task_logs(
        self,
        *,
        task_id: str,
        entries: list[dict[str, str]],
        upstream_service: str,
        created_at: str,
        max_lines: int = 500,
    ) -> int:
        """Persist a bounded log tail and publish one ordered invalidation event."""

        with self._lock, self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            last_sequence = 0
            for entry in entries:
                cursor = connection.execute(
                    "INSERT INTO task_logs(task_id,stream,message,created_at) VALUES(?,?,?,?)",
                    (task_id, entry["stream"], entry["message"], created_at),
                )
                last_sequence = int(cursor.lastrowid)
            count = int(
                connection.execute(
                    "SELECT COUNT(*) FROM task_logs WHERE task_id=?", (task_id,)
                ).fetchone()[0]
            )
            truncated = count > max_lines
            if truncated:
                connection.execute(
                    "DELETE FROM task_logs WHERE task_id=? AND sequence NOT IN "
                    "(SELECT sequence FROM task_logs WHERE task_id=? "
                    "ORDER BY sequence DESC LIMIT ?)",
                    (task_id, task_id, max_lines),
                )
                connection.execute(
                    "INSERT INTO task_log_state(task_id,truncated) VALUES(?,1) "
                    "ON CONFLICT(task_id) DO UPDATE SET truncated=1",
                    (task_id,),
                )
            event_id = self._insert_event(
                connection,
                upstream_service,
                "task.logs.appended",
                task_id,
                {"appended": len(entries), "lastSequence": last_sequence},
                created_at,
            )
        self._notify_events([event_id])
        return last_sequence

    def task_logs(self, task_id: str) -> tuple[list[dict[str, Any]], bool]:
        with self._lock, self._connect() as connection:
            rows = connection.execute(
                "SELECT sequence,stream,message,created_at FROM task_logs "
                "WHERE task_id=? ORDER BY sequence",
                (task_id,),
            ).fetchall()
            state = connection.execute(
                "SELECT truncated FROM task_log_state WHERE task_id=?", (task_id,)
            ).fetchone()
        return (
            [
                {
                    "sequence": int(row["sequence"]),
                    "stream": row["stream"],
                    "message": row["message"],
                    "createdAt": row["created_at"],
                }
                for row in rows
            ],
            bool(state and state["truncated"]),
        )

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.path, timeout=15)
        connection.row_factory = sqlite3.Row
        return connection

    def put(
        self, entity_type: str, entity_id: str, payload: dict[str, Any], updated_at: str
    ) -> None:
        with self._lock, self._connect() as connection:
            connection.execute(
                "INSERT INTO entities(entity_type, entity_id, payload_json, updated_at) "
                "VALUES(?,?,?,?) ON CONFLICT(entity_type, entity_id) DO UPDATE SET "
                "payload_json=excluded.payload_json, updated_at=excluded.updated_at",
                (entity_type, entity_id, json.dumps(payload, separators=(",", ":")), updated_at),
            )

    @staticmethod
    def _upsert_entity(
        connection: sqlite3.Connection,
        entity_type: str,
        entity_id: str,
        payload: dict[str, Any],
        updated_at: str,
    ) -> None:
        connection.execute(
            "INSERT INTO entities(entity_type, entity_id, payload_json, updated_at) "
            "VALUES(?,?,?,?) ON CONFLICT(entity_type, entity_id) DO UPDATE SET "
            "payload_json=excluded.payload_json, updated_at=excluded.updated_at",
            (
                entity_type,
                entity_id,
                json.dumps(payload, separators=(",", ":")),
                updated_at,
            ),
        )

    @staticmethod
    def _insert_event(
        connection: sqlite3.Connection,
        upstream_service: str,
        event_type: str,
        subject_id: str,
        payload: dict[str, Any],
        created_at: str,
    ) -> int:
        cursor = connection.execute(
            "INSERT INTO events("
            "upstream_service,event_type,subject_id,payload_json,created_at) "
            "VALUES(?,?,?,?,?)",
            (
                upstream_service,
                event_type,
                subject_id,
                json.dumps(payload, separators=(",", ":")),
                created_at,
            ),
        )
        return int(cursor.lastrowid)

    def put_many_with_event(
        self,
        entities: list[tuple[str, str, dict[str, Any], str]],
        *,
        upstream_service: str,
        event_type: str,
        subject_id: str,
        event_payload: dict[str, Any],
        created_at: str,
    ) -> int:
        """Atomically persist state and the ordered event consumed by upstreams."""

        with self._lock, self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            for entity_type, entity_id, payload, updated_at in entities:
                self._upsert_entity(
                    connection, entity_type, entity_id, payload, updated_at
                )
            event_id = self._insert_event(
                connection,
                upstream_service,
                event_type,
                subject_id,
                event_payload,
                created_at,
            )
        self._notify_events([event_id])
        return event_id

    def put_many_with_event_once(
        self,
        entities: list[tuple[str, str, dict[str, Any], str]],
        *,
        idempotency_namespace: str,
        idempotency_key: str,
        result_entity_id: str,
        upstream_service: str,
        event_type: str,
        subject_id: str,
        event_payload: dict[str, Any],
        created_at: str,
    ) -> bool:
        return self.put_many_with_events_once(
            entities,
            idempotency_namespace=idempotency_namespace,
            idempotency_key=idempotency_key,
            result_entity_id=result_entity_id,
            events=[
                {
                    "upstreamService": upstream_service,
                    "eventType": event_type,
                    "subjectId": subject_id,
                    "payload": event_payload,
                }
            ],
            created_at=created_at,
        )

    def put_many_with_events_once(
        self,
        entities: list[tuple[str, str, dict[str, Any], str]],
        *,
        idempotency_namespace: str,
        idempotency_key: str,
        result_entity_id: str,
        events: list[dict[str, Any]],
        created_at: str,
    ) -> bool:
        """Atomically apply state, ordered events, and a replay binding."""

        with self._lock, self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            existing = connection.execute(
                "SELECT task_id FROM idempotency "
                "WHERE upstream_service=? AND idempotency_key=?",
                (idempotency_namespace, idempotency_key),
            ).fetchone()
            if existing is not None:
                return False
            for entity_type, entity_id, payload, updated_at in entities:
                self._upsert_entity(connection, entity_type, entity_id, payload, updated_at)
            event_ids: list[int] = []
            for event in events:
                event_ids.append(self._insert_event(
                    connection,
                    str(event["upstreamService"]),
                    str(event["eventType"]),
                    str(event["subjectId"]),
                    dict(event.get("payload") or {}),
                    created_at,
                ))
            connection.execute(
                "INSERT INTO idempotency(upstream_service,idempotency_key,task_id) "
                "VALUES(?,?,?)",
                (idempotency_namespace, idempotency_key, result_entity_id),
            )
        self._notify_events(event_ids)
        return True

    def create_task_once(
        self,
        *,
        upstream_service: str,
        idempotency_key: str,
        task_id: str,
        task_payload: dict[str, Any],
        created_at: str,
    ) -> tuple[str, bool]:
        """Create task, idempotency binding, and creation event in one transaction."""

        with self._lock, self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT task_id FROM idempotency "
                "WHERE upstream_service=? AND idempotency_key=?",
                (upstream_service, idempotency_key),
            ).fetchone()
            if row is not None:
                return str(row["task_id"]), False
            self._upsert_entity(
                connection, "task", task_id, task_payload, created_at
            )
            connection.execute(
                "INSERT INTO idempotency(upstream_service,idempotency_key,task_id) "
                "VALUES(?,?,?)",
                (upstream_service, idempotency_key, task_id),
            )
            event_id = self._insert_event(
                connection,
                upstream_service,
                "task.created",
                task_id,
                {"state": "QUEUED"},
                created_at,
            )
        self._notify_events([event_id])
        return task_id, True

    def get(self, entity_type: str, entity_id: str) -> dict[str, Any] | None:
        with self._lock, self._connect() as connection:
            row = connection.execute(
                "SELECT payload_json FROM entities WHERE entity_type=? AND entity_id=?",
                (entity_type, entity_id),
            ).fetchone()
        return None if row is None else json.loads(row["payload_json"])

    def list(self, entity_type: str) -> list[dict[str, Any]]:
        with self._lock, self._connect() as connection:
            rows = connection.execute(
                "SELECT payload_json FROM entities WHERE entity_type=? "
                "ORDER BY updated_at DESC, entity_id",
                (entity_type,),
            ).fetchall()
        return [json.loads(row["payload_json"]) for row in rows]

    def list_page(
        self, entity_type: str, *, limit: int, offset: int, tenant_id: str | None = None,
    ) -> tuple[list[dict[str, Any]], int]:
        condition = "entity_type=?"
        params: list[Any] = [entity_type]
        if tenant_id is not None:
            if entity_type == "worker":
                condition += " AND (json_extract(payload_json, '$.metadata.tenantId')=? OR json_extract(payload_json, '$.metadata.remoteEnrollment') IS NULL)"
            else:
                condition += " AND json_extract(payload_json, '$.tenantId')=?"
            params.append(tenant_id)
        with self._lock, self._connect() as connection:
            total = int(connection.execute(
                "SELECT COUNT(*) FROM entities WHERE " + condition, params).fetchone()[0])
            rows = connection.execute(
                "SELECT payload_json FROM entities WHERE " + condition +
                " ORDER BY updated_at DESC, entity_id LIMIT ? OFFSET ?", (*params, limit, offset)
            ).fetchall()
        return [json.loads(row["payload_json"]) for row in rows], total

    def delete(self, entity_type: str, entity_id: str) -> None:
        with self._lock, self._connect() as connection:
            connection.execute("DELETE FROM entities WHERE entity_type=? AND entity_id=?", (entity_type, entity_id))

    def clear_ephemeral_observations(self) -> None:
        with self._lock, self._connect() as connection:
            connection.execute("DELETE FROM entities WHERE entity_type='worker_observation'")

    def latest_worker_observation(self, worker_id: str, epoch: str | None):
        with self._lock, self._connect() as connection:
            row = connection.execute(
                "SELECT payload_json FROM entities WHERE entity_type='worker_observation' "
                "AND json_extract(payload_json,'$.workerId')=? "
                "AND json_extract(payload_json,'$.epoch')=? AND json_extract(payload_json,'$.active')=1 "
                "ORDER BY updated_at DESC LIMIT 1", (worker_id, epoch)).fetchone()
        return json.loads(row["payload_json"]) if row else {}

    def list_task_page(
        self,
        *,
        upstream_service: str | None,
        worker_id: str | None,
        states: set[str],
        limit: int,
        offset: int,
    ) -> tuple[list[dict[str, Any]], int]:
        clauses = ["entity_type='task'"]
        params: list[Any] = []
        if upstream_service:
            clauses.append("json_extract(payload_json, '$.spec.upstreamService') = ?")
            params.append(upstream_service)
        if worker_id:
            clauses.append("json_extract(payload_json, '$.assignedWorkerId') = ?")
            params.append(worker_id)
        if states:
            placeholders = ",".join("?" for _ in states)
            clauses.append(f"json_extract(payload_json, '$.state') IN ({placeholders})")
            params.extend(sorted(states))
        where = " AND ".join(clauses)
        with self._lock, self._connect() as connection:
            total = int(
                connection.execute(
                    f"SELECT COUNT(*) FROM entities WHERE {where}",
                    tuple(params),
                ).fetchone()[0]
            )
            rows = connection.execute(
                f"SELECT payload_json FROM entities WHERE {where} "
                "ORDER BY updated_at DESC, entity_id LIMIT ? OFFSET ?",
                tuple([*params, limit, offset]),
            ).fetchall()
        return [json.loads(row["payload_json"]) for row in rows], total

    def task_for_key(self, upstream_service: str, key: str) -> str | None:
        with self._lock, self._connect() as connection:
            row = connection.execute(
                "SELECT task_id FROM idempotency WHERE upstream_service=? AND idempotency_key=?",
                (upstream_service, key),
            ).fetchone()
        return None if row is None else str(row["task_id"])

    def bind_task_key(self, upstream_service: str, key: str, task_id: str) -> None:
        with self._lock, self._connect() as connection:
            connection.execute(
                "INSERT INTO idempotency(upstream_service,idempotency_key,task_id) VALUES(?,?,?)",
                (upstream_service, key, task_id),
            )

    def reserve_entity_once(
        self,
        *,
        namespace: str,
        idempotency_key: str,
        entity_type: str,
        entity_id: str,
        payload: dict[str, Any],
        created_at: str,
    ) -> tuple[str, bool]:
        """Atomically reserve an external side effect before calling a provider."""

        with self._lock, self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT task_id FROM idempotency "
                "WHERE upstream_service=? AND idempotency_key=?",
                (namespace, idempotency_key),
            ).fetchone()
            if row is not None:
                return str(row["task_id"]), False
            self._upsert_entity(connection, entity_type, entity_id, payload, created_at)
            connection.execute(
                "INSERT INTO idempotency(upstream_service,idempotency_key,task_id) "
                "VALUES(?,?,?)",
                (namespace, idempotency_key, entity_id),
            )
            return entity_id, True

    def append_event(
        self,
        upstream_service: str,
        event_type: str,
        subject_id: str,
        payload: dict[str, Any],
        created_at: str,
    ) -> int:
        with self._lock, self._connect() as connection:
            event_id = self._insert_event(
                connection,
                upstream_service,
                event_type,
                subject_id,
                payload,
                created_at,
            )
        self._notify_events([event_id])
        return event_id

    def events(self, after: int, upstream_service: str | None) -> list[dict[str, Any]]:
        clauses = ["event_id > ?"]
        params: list[Any] = [after]
        if upstream_service:
            clauses.append("upstream_service = ?")
            params.append(upstream_service)
        with self._lock, self._connect() as connection:
            rows = connection.execute(
                f"SELECT * FROM events WHERE {' AND '.join(clauses)} ORDER BY event_id LIMIT 500",
                tuple(params),
            ).fetchall()
        return [
            {
                "eventId": row["event_id"],
                "upstreamService": row["upstream_service"],
                "eventType": row["event_type"],
                "subjectId": row["subject_id"],
                "payload": json.loads(row["payload_json"]),
                "createdAt": row["created_at"],
            }
            for row in rows
        ]

    def latest_event_id(self) -> int:
        """Return the durable event high-water mark without replaying history."""

        with self._lock, self._connect() as connection:
            row = connection.execute(
                "SELECT COALESCE(MAX(event_id), 0) AS event_id FROM events"
            ).fetchone()
        return int(row["event_id"] if row is not None else 0)
