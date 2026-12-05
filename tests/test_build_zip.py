import hashlib
import json
import shutil
import subprocess
import sys
from pathlib import Path
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
NAME = "astrbot_plugin_personal_agent_bridge"


def test_metadata_and_schema_defaults():
    assert (ROOT / "metadata.yaml").read_text(encoding="utf-8").splitlines() == [
        f"name: {NAME}",
        "display_name: Personal Agent Bridge",
        "desc: Route selected AstrBot personas to Personal Agent and deliver L3 proactive notifications",
        "author: wbw1537",
        "version: 0.3.0",
        'astrbot_version: ">=4.29.4,<5"',
        "repo: https://github.com/wbw1537/astrbot_plugin_personal_agent_bridge",
    ]
    schema = json.loads((ROOT / "_conf_schema.json").read_text(encoding="utf-8"))
    assert {
        key: (value["type"], value["default"]) for key, value in schema.items()
    } == {
        "enabled": ("bool", True),
        "agent_url": ("string", "https://personal-agent.example.lan:4443"),
        "token_file": ("string", "data/personal-agent-bridge/agent.token"),
        "ca_file": ("string", "data/personal-agent-bridge/ca.pem"),
        "principal_id": ("string", "owner"),
        "target_personas": ("list", ["V-瓦莱莉"]),
        "turn_timeout_seconds": ("int", 95),
        "enable_audio_transcription": ("bool", True),
        "proactive_enabled": ("bool", True),
        "proactive_target_umos": ("list", []),
        "state_file": ("string", f"data/plugin_data/{NAME}/state.json"),
        "timezone": ("string", "Asia/Shanghai"),
    }


def test_archive_layout_content_hash_and_package_import(tmp_path):
    checkout = tmp_path / NAME
    shutil.copytree(
        ROOT,
        checkout,
        ignore=shutil.ignore_patterns(
            ".venv", "dist", "__pycache__", ".pytest_cache", ".ruff_cache"
        ),
    )
    (checkout / ".venv").mkdir()
    (checkout / ".venv" / "forbidden.py").touch()
    (checkout / "personal_agent_bridge" / "__pycache__").mkdir()
    script = checkout / "scripts" / "build_zip.py"
    archive = checkout / "dist" / f"{NAME}.zip"

    command = [sys.executable, str(script)]
    first = subprocess.run(
        command, cwd=tmp_path, check=True, capture_output=True, text=True
    )
    checksum = hashlib.sha256(archive.read_bytes()).hexdigest()
    assert f"SHA-256: {checksum}" in first.stdout
    assert f"({archive.stat().st_size} bytes)" in first.stdout
    subprocess.run(command, cwd=tmp_path, check=True, capture_output=True)
    assert hashlib.sha256(archive.read_bytes()).hexdigest() == checksum

    files = {"main.py", "metadata.yaml", "_conf_schema.json"} | {
        f"personal_agent_bridge/{path.name}"
        for path in (ROOT / "personal_agent_bridge").glob("*.py")
    }
    unpacked = tmp_path / "unpacked"
    with ZipFile(archive) as zipped:
        assert zipped.testzip() is None
        assert set(zipped.namelist()) == {f"{NAME}/{file}" for file in files}
        for file in files:
            assert zipped.read(f"{NAME}/{file}") == (ROOT / file).read_bytes()
            assert f"{NAME}/{file}" in first.stdout
        zipped.extractall(unpacked)
    subprocess.run(
        [sys.executable, "-c", f"from {NAME}.main import PersonalAgentBridgePlugin"],
        cwd=unpacked,
        check=True,
    )
