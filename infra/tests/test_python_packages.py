"""The obs_sdk wheel, plugins.zip and requirements.txt that MWAA installs."""

from __future__ import annotations

import zipfile
from pathlib import Path

from obs_infra.python_packages import _build, _tree_digest, build_mwaa_python_artifacts, file_digest

REPO_ROOT = Path(__file__).resolve().parents[2]
SDK_DIR = REPO_ROOT / "sdk"


def build(output_dir: Path):
    return build_mwaa_python_artifacts(SDK_DIR, output_dir, airflow_version="3.3.1", python_version="3.12")


def test_plugins_zip_holds_only_the_sdk_wheel(tmp_path: Path) -> None:
    artifacts = build(tmp_path)
    assert artifacts.wheel_name == "obs_sdk-0.1.0-py3-none-any.whl"
    with zipfile.ZipFile(artifacts.plugins_zip) as plugins:
        assert plugins.namelist() == [artifacts.wheel_name]
        wheel_path = tmp_path / artifacts.wheel_name
        wheel_path.write_bytes(plugins.read(artifacts.wheel_name))
    with zipfile.ZipFile(wheel_path) as wheel:
        names = wheel.namelist()
    assert "obs_sdk/integrations/airflow.py" in names
    assert "obs_sdk/store/redshift_data.py" in names
    assert not any(name.startswith("tests/") for name in names)


def test_requirements_pin_airflow_constraints_and_install_the_wheel(tmp_path: Path) -> None:
    artifacts = build(tmp_path)
    assert artifacts.requirements_txt.read_text().splitlines() == [
        '--constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.3.1/constraints-3.12.txt"',
        "/usr/local/airflow/plugins/obs_sdk-0.1.0-py3-none-any.whl",
    ]


def test_build_is_reproducible(tmp_path: Path) -> None:
    """Identical sources must give identical files, or every deploy would update MWAA."""
    first = build(tmp_path / "a")
    _build.cache_clear()
    second = build(tmp_path / "b")
    assert file_digest(first.plugins_zip) == file_digest(second.plugins_zip)
    assert file_digest(first.requirements_txt) == file_digest(second.requirements_txt)


def test_source_digest_ignores_local_build_output(tmp_path: Path) -> None:
    before = _tree_digest(SDK_DIR)
    cache = SDK_DIR / "src" / "obs_sdk" / "__pycache__" / "obs_test_marker.pyc"
    cache.parent.mkdir(exist_ok=True)
    cache.write_bytes(b"x")
    try:
        assert _tree_digest(SDK_DIR) == before
    finally:
        cache.unlink()
