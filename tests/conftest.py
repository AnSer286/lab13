"""Фикстуры интеграционных тестов: живой NATS и экземпляры Go-агента.

Тесты требуют бинарь nats-server. Если его нет — тесты пропускаются с
пояснением, а не падают (см. README, раздел про запуск).
"""

from __future__ import annotations

import contextlib
import os
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
AGENT_DIR = ROOT / "agent"
ORCHESTRATOR_DIR = ROOT / "orchestrator"

if str(ORCHESTRATOR_DIR) not in sys.path:
    sys.path.insert(0, str(ORCHESTRATOR_DIR))

BINARY_EXT = ".exe" if os.name == "nt" else ""


def _find_nats_server() -> Path | None:
    """Найти nats-server в PATH или в GOPATH/bin."""
    found = shutil.which("nats-server")
    if found:
        return Path(found)
    gopath = subprocess.run(
        ["go", "env", "GOPATH"], stdout=subprocess.PIPE, text=True
    ).stdout.strip()
    if gopath:
        candidate = Path(gopath) / "bin" / f"nats-server{BINARY_EXT}"
        if candidate.exists():
            return candidate
    return None


def _free_port() -> int:
    with contextlib.closing(socket.socket(socket.AF_INET, socket.SOCK_STREAM)) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _wait_port(host: str, port: int, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with contextlib.closing(socket.socket(socket.AF_INET, socket.SOCK_STREAM)) as sock:
            sock.settimeout(0.5)
            if sock.connect_ex((host, port)) == 0:
                return
        time.sleep(0.1)
    raise TimeoutError(f"порт {host}:{port} не открылся за {timeout} с")


def _stop(proc: subprocess.Popen) -> None:
    """Остановить процесс, при необходимости — принудительно."""
    if proc.poll() is not None:
        return
    proc.terminate()
    with contextlib.suppress(subprocess.TimeoutExpired):
        proc.wait(timeout=5)
    if proc.poll() is None:
        proc.kill()
        proc.wait(timeout=5)


@pytest.fixture(scope="session")
def nats_url() -> str:
    """Поднять локальный nats-server на свободном порту."""
    binary = _find_nats_server()
    if binary is None:
        pytest.skip(
            "нужен nats-server: go install github.com/nats-io/nats-server/v2@latest"
        )

    port = _free_port()
    proc = subprocess.Popen(
        [str(binary), "-a", "127.0.0.1", "-p", str(port)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        _wait_port("127.0.0.1", port)
        yield f"nats://127.0.0.1:{port}"
    finally:
        _stop(proc)


@pytest.fixture(scope="session")
def agent_binary() -> Path:
    """Собрать Go-агента один раз на сессию."""
    binary = ROOT / "bin" / f"agent{BINARY_EXT}"
    binary.parent.mkdir(parents=True, exist_ok=True)
    build = subprocess.run(
        ["go", "build", "-o", str(binary), "."],
        cwd=str(AGENT_DIR),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if build.returncode != 0:
        pytest.fail("go build агента не удался: " + build.stderr.decode("utf-8", "replace"))
    return binary


@pytest.fixture()
def start_agents(nats_url, agent_binary):
    """Фабрика: запустить N экземпляров агента и погасить их после теста."""
    started: list[subprocess.Popen] = []

    def _start(count: int = 1, catalog: Path | None = None) -> list[str]:
        ids = []
        for index in range(1, count + 1):
            agent_id = f"agent-{index}"
            proc = subprocess.Popen(
                [
                    str(agent_binary),
                    "-id",
                    agent_id,
                    "-catalog",
                    str(catalog or AGENT_DIR / "catalog.json"),
                ],
                env={**os.environ, "NATS_URL": nats_url},
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            started.append(proc)
            ids.append(agent_id)
        # Дать агентам время оформить подписку на тему.
        time.sleep(1.5)
        return ids

    try:
        yield _start
    finally:
        for proc in started:
            _stop(proc)
