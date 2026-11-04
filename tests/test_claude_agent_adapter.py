import base64
import io
import json
import subprocess

import pytest
from worker_orchestrator import claude_agent_adapter as adapter


def run_adapter(monkeypatch, capsys, result, *, packet=None, returncode=0):
    calls = []
    monkeypatch.setattr(adapter.sys, 'stdin', io.StringIO(json.dumps(packet or {'prompt': 'synthetic prompt', 'variables': {}})))
    def run(args, **kwargs):
        calls.append((args, kwargs))
        return subprocess.CompletedProcess(args, returncode, json.dumps(result), 'synthetic-private-diagnostic')
    monkeypatch.setattr(adapter.subprocess, 'run', run)
    adapter.main()
    return json.loads(capsys.readouterr().out), calls


def test_claude_bridge_keeps_subscription_auth_and_disables_tools_and_mcp(monkeypatch, capsys):
    result, calls = run_adapter(monkeypatch, capsys, {'type': 'result', 'subtype': 'success', 'is_error': False, 'result': '{"answer":42}'})
    assert result == {'text': '{"answer":42}', 'json_payload': {'answer': 42}, 'model': 'user-claude'}
    args, options = calls[0]
    assert args[:3] == ['claude', '-p', '--safe-mode']
    assert args[args.index('--tools') + 1] == ''
    assert args[args.index('--mcp-config') + 1] == '{"mcpServers":{}}'
    assert '--strict-mcp-config' in args and '--no-session-persistence' in args
    assert '--bare' not in args and '--dangerously-skip-permissions' not in args
    message = json.loads(options['input'])
    assert message['type'] == 'user' and message['message']['role'] == 'user'
    assert 'synthetic prompt' in message['message']['content'][0]['text']
    assert 'variables' not in ' '.join(args)


def test_claude_image_inputs_use_native_content_blocks_including_nested_json(monkeypatch, capsys):
    data = base64.b64encode(b'synthetic-image-bytes').decode()
    packet = {'prompt': 'inspect fixture', 'variables': {'frozen': json.dumps({'image': 'data:image/png;base64,' + data})}}
    result, calls = run_adapter(monkeypatch, capsys, {'result': 'a plain answer'}, packet=packet)
    content = json.loads(calls[0][1]['input'])['message']['content']
    assert content[1] == {'type': 'image', 'source': {'type': 'base64', 'media_type': 'image/png', 'data': data}}
    assert '[Attached image 1]' in content[0]['text']
    assert result['json_payload'] is None


@pytest.mark.parametrize('response', [
    {'result': 'private error', 'is_error': True},
    {'result': 'partial output', 'subtype': 'error_max_turns'},
    {'result': ''},
    ['wrong envelope'],
])
def test_claude_does_not_accept_errors_as_model_answers(monkeypatch, capsys, response):
    with pytest.raises(ValueError):
        run_adapter(monkeypatch, capsys, response)
    assert not capsys.readouterr().out


def test_claude_prefers_native_structured_output(monkeypatch, capsys):
    result, _ = run_adapter(monkeypatch, capsys, {'result': 'completed', 'structured_output': {'answer': 42}})
    assert result['json_payload'] == {'answer': 42}


def test_claude_rejects_process_failures_without_printing_diagnostics(monkeypatch, capsys):
    with pytest.raises(ValueError, match='CLAUDE_EXECUTION_FAILED'):
        run_adapter(monkeypatch, capsys, {'result': 'synthetic-private-output'}, returncode=1)
    assert not capsys.readouterr().out


@pytest.mark.parametrize('image', ['data:image/svg+xml;base64,PHN2Zy8+', 'data:image/png;base64,not-base64!'])
def test_invalid_images_fail_before_starting_claude(monkeypatch, image):
    monkeypatch.setattr(adapter.sys, 'stdin', io.StringIO(json.dumps({'prompt': 'fixture', 'variables': {'image': image}})))
    monkeypatch.setattr(adapter.subprocess, 'run', lambda *args, **kwargs: pytest.fail('invalid images must not start a model'))
    with pytest.raises(ValueError):
        adapter.main()
