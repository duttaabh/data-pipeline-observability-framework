"""Build the files MWAA uses to install obs_sdk: plugins.zip (holding the SDK wheel) and requirements.txt.

MWAA's documented way to install a private package: put the wheel in plugins.zip, which MWAA
extracts to /usr/local/airflow/plugins, and reference it from requirements.txt.

The build is reproducible (fixed timestamps), so the files only change when the SDK changes.
That matters because every new plugins.zip or requirements.txt version makes `cdk deploy`
update the MWAA environment, which takes 20 to 30 minutes.
"""

from __future__ import annotations

import hashlib
import os
import shutil
import subprocess
import sys
import tempfile
import zipfile
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

PLUGINS_DIR_ON_MWAA = "/usr/local/airflow/plugins"
# 1980-01-01: the earliest timestamp a zip file can store.
_REPRODUCIBLE_EPOCH = 315532800
_IGNORE = shutil.ignore_patterns(".venv", "build", "dist", "*.egg-info", "__pycache__", ".pytest_cache", "tests")


@dataclass(frozen=True)
class MwaaPythonArtifacts:
    directory: Path
    wheel_name: str

    @property
    def plugins_zip(self) -> Path:
        return self.directory / "plugins.zip"

    @property
    def requirements_txt(self) -> Path:
        return self.directory / "requirements.txt"


def build_mwaa_python_artifacts(
    sdk_dir: Path, output_dir: Path, *, airflow_version: str, python_version: str
) -> MwaaPythonArtifacts:
    return _build(sdk_dir.resolve(), output_dir.resolve(), airflow_version, python_version, _tree_digest(sdk_dir))


def file_digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


@lru_cache(maxsize=8)
def _build(sdk_dir: Path, output_dir: Path, airflow_version: str, python_version: str, _digest: str) -> MwaaPythonArtifacts:
    output_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp:
        project = Path(tmp) / "sdk"
        shutil.copytree(sdk_dir, project, ignore=_IGNORE)
        wheel_dir = Path(tmp) / "wheel"
        wheel_dir.mkdir()
        result = subprocess.run(
            [sys.executable, "-c", "import sys, setuptools.build_meta as b; b.build_wheel(sys.argv[1])", str(wheel_dir)],
            cwd=project,
            env={**os.environ, "SOURCE_DATE_EPOCH": str(_REPRODUCIBLE_EPOCH)},
            capture_output=True,
            text=True,
        )
        if result.returncode != 0:
            raise RuntimeError(f"Building the obs_sdk wheel failed:\n{result.stdout}\n{result.stderr}")
        (wheel,) = wheel_dir.glob("*.whl")
        _write_reproducible_zip(output_dir / "plugins.zip", {wheel.name: wheel.read_bytes()})

    constraints = (
        f"https://raw.githubusercontent.com/apache/airflow/constraints-{airflow_version}/constraints-{python_version}.txt"
    )
    (output_dir / "requirements.txt").write_text(
        f'--constraint "{constraints}"\n{PLUGINS_DIR_ON_MWAA}/{wheel.name}\n', encoding="utf-8"
    )
    return MwaaPythonArtifacts(directory=output_dir, wheel_name=wheel.name)


def _write_reproducible_zip(path: Path, files: dict[str, bytes]) -> None:
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name in sorted(files):
            info = zipfile.ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
            info.external_attr = 0o644 << 16
            info.compress_type = zipfile.ZIP_DEFLATED
            archive.writestr(info, files[name])


def _tree_digest(directory: Path) -> str:
    """Hash of the SDK sources that go into the wheel, used to cache builds within one synth."""
    digest = hashlib.sha256()
    for path in sorted(directory.rglob("*")):
        relative = path.relative_to(directory)
        if any(_IGNORE(str(path.parent), [part]) for part in relative.parts) or not path.is_file():
            continue
        digest.update(str(relative).encode())
        digest.update(path.read_bytes())
    return digest.hexdigest()
