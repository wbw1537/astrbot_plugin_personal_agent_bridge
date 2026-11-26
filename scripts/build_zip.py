"""Build a reproducible AstrBot plugin archive from runtime files."""

import hashlib
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

PLUGIN_NAME = "astrbot_plugin_personal_agent_bridge"
PLUGIN_ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    dist = PLUGIN_ROOT / "dist"
    dist.mkdir(exist_ok=True)
    archive = dist / f"{PLUGIN_NAME}.zip"
    files = [
        PLUGIN_ROOT / name for name in ("metadata.yaml", "_conf_schema.json", "main.py")
    ]
    files += sorted((PLUGIN_ROOT / "personal_agent_bridge").glob("*.py"))

    with ZipFile(archive, "w") as zipped:
        for path in files:
            name = f"{PLUGIN_NAME}/{path.relative_to(PLUGIN_ROOT).as_posix()}"
            info = ZipInfo(name)
            info.external_attr = 0o100644 << 16
            zipped.writestr(info, path.read_bytes(), compress_type=ZIP_DEFLATED)
            print(name)

    print(f"{archive} ({archive.stat().st_size} bytes)")
    print(f"SHA-256: {hashlib.sha256(archive.read_bytes()).hexdigest()}")


if __name__ == "__main__":
    main()
