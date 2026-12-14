"""scripts/deploy_env.py: deploy.env parsing and precedence."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest
from conftest import REPO_ROOT

sys.path.insert(0, str(REPO_ROOT / "scripts"))
from deploy_env import DeployEnvError, read_deploy_env, resolve  # noqa: E402

SCRIPT = REPO_ROOT / "scripts" / "deploy_env.py"


def write(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "deploy.env"
    path.write_text(text)
    return path


def test_parses_values_comments_and_quotes(tmp_path: Path) -> None:
    path = write(tmp_path, "# comment\nAWS_PROFILE=my-aws-profile   # inline comment\n\nAWS_REGION='us-east-2'\n")
    assert read_deploy_env(path) == {"AWS_PROFILE": "my-aws-profile", "AWS_REGION": "us-east-2"}


def test_missing_file_is_empty(tmp_path: Path) -> None:
    assert read_deploy_env(tmp_path / "nope.env") == {}


def test_rejects_unknown_keys(tmp_path: Path) -> None:
    with pytest.raises(DeployEnvError, match="AWS_SECRET_ACCESS_KEY"):
        read_deploy_env(write(tmp_path, "AWS_SECRET_ACCESS_KEY=abc\n"))


def test_file_wins_over_the_shell_and_stack_name_has_a_default() -> None:
    settings = resolve(
        environ={"AWS_PROFILE": "default", "AWS_REGION": "us-east-1"},
        file_values={"AWS_PROFILE": "my-aws-profile", "AWS_REGION": "us-east-2"},
    )
    assert settings == {"AWS_PROFILE": "my-aws-profile", "AWS_REGION": "us-east-2", "STACK_NAME": "ObsPocStack"}


def test_environment_fills_keys_the_file_leaves_out() -> None:
    settings = resolve(environ={"AWS_PROFILE": "default"}, file_values={"AWS_REGION": "us-east-2"})
    assert settings == {"AWS_PROFILE": "default", "AWS_REGION": "us-east-2", "STACK_NAME": "ObsPocStack"}


def test_shell_output_is_quoted_exports(tmp_path: Path) -> None:
    path = write(tmp_path, "AWS_PROFILE=my-aws-profile\nAWS_REGION=us-east-2\n")
    env = {"PATH": "/usr/bin:/bin", "DEPLOY_ENV_FILE": str(path), "AWS_PROFILE": "default", "AWS_REGION": "us-east-1"}
    result = subprocess.run([sys.executable, str(SCRIPT), "--shell"], env=env, capture_output=True, text=True, check=True)
    assert result.stdout.splitlines() == [
        "export AWS_PROFILE=my-aws-profile",
        "export AWS_REGION=us-east-2",
        "export STACK_NAME=ObsPocStack",
    ]
    assert "AWS_PROFILE=default from your shell is overridden by AWS_PROFILE=my-aws-profile" in result.stderr


def test_shell_output_fails_the_caller_on_a_bad_file(tmp_path: Path) -> None:
    path = write(tmp_path, "REGION=us-east-2\n")
    env = {"PATH": "/usr/bin:/bin", "DEPLOY_ENV_FILE": str(path)}
    script = f'set -e; eval "$({sys.executable} {SCRIPT} --shell)"; echo unreachable'
    result = subprocess.run(["bash", "-c", script], env=env, capture_output=True, text=True)
    assert result.returncode != 0
    assert "unreachable" not in result.stdout
    assert "expected one of AWS_PROFILE" in result.stderr
