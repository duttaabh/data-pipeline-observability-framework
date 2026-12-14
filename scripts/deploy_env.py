#!/usr/bin/env python3
"""Deployment settings for this checkout: AWS profile, region and stack name.

They live in deploy.env at the repo root (git-ignored; copy deploy.env.example):

    AWS_PROFILE=my-profile
    AWS_REGION=us-east-2
    STACK_NAME=ObsPocStack        # optional

The file wins over AWS_PROFILE and AWS_REGION already exported in your shell, so a shell set up
for another account can't redirect a deploy. A warning is printed when they differ. Environment
values are only used for keys the file doesn't set. For a one-off change, point DEPLOY_ENV_FILE
at another file: `DEPLOY_ENV_FILE=other.env scripts/cdk.sh diff`.

Used by scripts/cdk.sh and scripts/sync_dags.sh (through `--shell`), scripts/warehouse.py
and infra/app.py.
"""

from __future__ import annotations

import os
import shlex
import sys
from collections.abc import Mapping
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_FILE = REPO_ROOT / "deploy.env"
KEYS = ("AWS_PROFILE", "AWS_REGION", "STACK_NAME")
DEFAULT_STACK_NAME = "ObsPocStack"


class DeployEnvError(ValueError):
    pass


def read_deploy_env(path: str | Path = DEFAULT_FILE) -> dict[str, str]:
    """Parse KEY=VALUE lines. Blank lines and # comments are ignored. Missing file: empty dict."""
    path = Path(os.environ.get("DEPLOY_ENV_FILE", path))
    if not path.exists():
        return {}
    values: dict[str, str] = {}
    for number, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        line = raw.split("#", 1)[0].strip()
        if not line:
            continue
        key, sep, value = line.partition("=")
        key, value = key.strip(), value.strip().strip("'\"")
        if not sep or key not in KEYS:
            raise DeployEnvError(f"{path}:{number}: expected one of {', '.join(KEYS)} as KEY=VALUE, got {raw!r}")
        if value:
            values[key] = value
    return values


def resolve(environ: Mapping[str, str] | None = None, file_values: Mapping[str, str] | None = None) -> dict[str, str]:
    """Settings from deploy.env, falling back to the environment for keys the file doesn't set."""
    environ = os.environ if environ is None else environ
    file_values = read_deploy_env() if file_values is None else file_values
    merged = {key: file_values.get(key) or environ.get(key, "") for key in KEYS}
    merged["STACK_NAME"] = merged["STACK_NAME"] or DEFAULT_STACK_NAME
    return {key: value for key, value in merged.items() if value}


def overridden_shell_values(environ: Mapping[str, str], file_values: Mapping[str, str]) -> list[str]:
    """Shell variables that deploy.env overrides, for a warning."""
    return [
        f"{key}={environ[key]} from your shell is overridden by {key}={value} from deploy.env"
        for key, value in file_values.items()
        if environ.get(key) and environ[key] != value
    ]


def main() -> int:
    if sys.argv[1:] != ["--shell"]:
        print("usage: deploy_env.py --shell   (prints export lines for bash)", file=sys.stderr)
        return 2
    try:
        file_values = read_deploy_env()
        settings = resolve(file_values=file_values)
    except DeployEnvError as error:
        print(f"echo {shlex.quote(str(error))} >&2; false")
        return 0
    for warning in overridden_shell_values(os.environ, file_values):
        print(f"Note: {warning}", file=sys.stderr)
    for key, value in settings.items():
        print(f"export {key}={shlex.quote(value)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
