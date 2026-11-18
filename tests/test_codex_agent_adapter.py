import json
from pathlib import Path
import subprocess

import pytest

from worker_orchestrator.codex_agent_adapter import attach_images, run_passive


def test_text_contract_preserves_deep_schema_without_image_traversal(tmp_path):
    schema = {'type': 'string'}
    for _ in range(24):
        schema = {'properties': {'nested': schema}}
    prompt = json.dumps({'contract': schema}, indent=2)
    packet = {'messages': [{'role': 'user', 'content': prompt}]}
    arguments = []
    assert attach_images(packet, tmp_path, arguments) == packet
    assert arguments == []


def test_embedded_image_is_still_materialized(tmp_path):
    prompt = json.dumps({'image': 'data:image/png;base64,aGVsbG8='})
    arguments = []
    result = attach_images({'prompt': prompt}, tmp_path, arguments)
    assert arguments == ['--image', str(tmp_path / 'input-0.png')]
    assert json.loads(result['prompt'])['image'] == arguments[1]
    assert (tmp_path / 'input-0.png').read_bytes() == b'hello'


@pytest.mark.parametrize(('message', 'budget', 'attempts', 'expected'), [
    ('stream disconnected before completion', 90, 2, None),
    ('stream disconnected before completion', 30, 1, 'LOCAL_AGENT_NETWORK_FAILED'),
    ('unexpected status 401 Unauthorized', 90, 1, 'LOCAL_AGENT_AUTH_FAILED'),
    ('unexpected status 429 Too Many Requests', 90, 1, 'LOCAL_AGENT_RATE_LIMITED'),
    ('private unclassified error', 90, 1, 'LOCAL_AGENT_EXIT_FAILED'),
])
def test_passive_inference_retries_only_transient_failure_with_time_left(
        monkeypatch, tmp_path, message, budget, attempts, expected):
    output = tmp_path / 'answer'
    received = []

    def run(command, *, input, stdout, cwd, timeout, **kwargs):
        received.append((input, timeout))
        if len(received) == 1:
            stdout.write((json.dumps({'type': 'turn.failed', 'error': {'message': message}}) + '\n').encode())
            return subprocess.CompletedProcess(command, 1)
        Path(cwd, 'answer').write_text('OK')
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr(subprocess, 'run', run)
    assert run_passive(['codex'], 'frozen prompt', tmp_path, output, budget) == expected
    assert [prompt for prompt, _ in received] == ['frozen prompt'] * attempts
    assert all(0 < seconds <= budget for _, seconds in received)


def test_passive_cli_timeout_does_not_start_another_turn(monkeypatch, tmp_path):
    def run(command, *, timeout, **kwargs):
        raise subprocess.TimeoutExpired(command, timeout)

    monkeypatch.setattr(subprocess, 'run', run)
    assert run_passive(['codex'], 'prompt', tmp_path, tmp_path / 'answer', 90) == 'LOCAL_AGENT_TIMEOUT'
