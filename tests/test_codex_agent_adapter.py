import json

from worker_orchestrator.codex_agent_adapter import attach_images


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
