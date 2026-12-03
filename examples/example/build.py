"""Build a standalone Linux Python worker bundle without downloading dependencies."""

import argparse
from pathlib import Path
import shutil
import tempfile
import zipapp

HERE = Path(__file__).resolve().parent
SDK = HERE.parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path)
    target = parser.parse_args().destination.resolve()
    target.mkdir(mode=0o700, parents=True, exist_ok=False)
    (target / "bin").mkdir()
    with tempfile.TemporaryDirectory() as tmp:
        source = Path(tmp)
        shutil.copytree(
            SDK / "local_api_sdk", source / "local_api_sdk",
            ignore=shutil.ignore_patterns("__pycache__"),
        )
        shutil.copyfile(HERE / "worker.py", source / "worker.py")
        resource = source / "example_contract"
        resource.mkdir()
        (resource / "__init__.py").touch()
        shutil.copyfile(HERE / "openapi.json", resource / "openapi.json")
        zipapp.create_archive(
            source, target / "bin" / "example",
            interpreter="/usr/bin/python3 -I", main="worker:main", compressed=True,
        )
    for name in ("plugin.json", "openapi.json"):
        shutil.copyfile(HERE / name, target / name)


if __name__ == "__main__":
    main()
