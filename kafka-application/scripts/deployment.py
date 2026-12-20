"""Compose selection for host tools. Never read secrets as shell commands."""
import os
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1]


def selection(env=None, *, dashboard=True):
    env = os.environ if env is None else env
    mode = env.get("STACK_MODE", "local")
    if mode not in ("local", "distributed"):
        raise ValueError("Expected STACK_MODE=local or distributed")
    remote = mode == "distributed"
    default_lab = dashboard and not remote
    project = env.get("COMPOSE_PROJECT_NAME", "nt132-kafka-test-4b" if default_lab else "nt132-kafka")
    filename = env.get("STACK_ENV", ".env.vm" if remote else ".env.test4b" if default_lab else ".env")
    if not re.fullmatch(r"nt132-kafka(?:-[a-z0-9-]+)?", project):
        raise ValueError("Unexpected Compose project")
    if not re.fullmatch(r"\.env(?:\.[a-zA-Z0-9_-]+)?", filename) or filename.endswith(".example"):
        raise ValueError("Unexpected STACK_ENV")
    if (filename == ".env.vm" and not remote) or (remote and filename == ".env.test4b"):
        raise ValueError("STACK_ENV does not match STACK_MODE")
    cmd = ["docker", "compose", "-p", project, "--env-file", filename]
    for suffix in ("", ".local", ".cdc", ".cdc.local") + ((".distributed",) if remote else ()):
        cmd += ["-f", "docker-compose"+suffix+".yml"]
    return project, filename, remote, cmd + ["--profile", "inventory"]


def host_env(project, filename):
    env = dict(os.environ, COMPOSE_PROJECT_NAME=project, STACK_ENV=filename,
               PYTHONUTF8="1", MSYS_NO_PATHCONV="1")
    env.pop("COMPOSE_PROFILES", None)
    return env
