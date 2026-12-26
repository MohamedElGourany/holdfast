"""A PostgreSQL server of our own, so that it can be restarted at the worst moment."""

import os
import pwd
import shutil
import subprocess
import tempfile
from pathlib import Path
from typing import Literal


def find_binaries() -> Path:
    found = sorted(Path("/usr/lib/postgresql").glob("*/bin/initdb"), key=lambda p: int(p.parts[-3]))
    if found:
        return found[-1].parent
    initdb = shutil.which("initdb")
    if initdb is None:
        raise SystemExit("Cannot find initdb. Install the PostgreSQL server, or put its programs on the PATH.")
    return Path(initdb).parent


class Cluster:
    def __init__(self, port: int) -> None:
        self.port = port
        self._bin = find_binaries()
        self._dir = Path(tempfile.mkdtemp(prefix="holdfast-crash-"))
        self._user: dict[str, object] = {}
        if os.getuid() == 0:  # The server refuses to run as root.
            user = pwd.getpwnam("postgres")
            os.chown(self._dir, user.pw_uid, user.pw_gid)
            self._user = {"user": user.pw_uid, "group": user.pw_gid, "extra_groups": []}
        self._run("initdb", "-D", str(self._dir / "data"), "-U", "postgres", "-A", "trust", "-E", "UTF8")
        self.start()

    def dsn(self, database: str) -> str:
        return f"postgresql://postgres@127.0.0.1:{self.port}/{database}"

    def start(self) -> None:
        options = f"-p {self.port} -k {self._dir} -c listen_addresses=127.0.0.1"
        self._control("start", "-l", str(self._dir / "log"), "-o", options)

    def restart(self, mode: Literal["fast", "immediate"]) -> None:
        """`immediate` is as good as a crash: the server recovers from its log when it starts again."""
        self._control("stop", "-m", mode)
        self.start()

    def remove(self) -> None:
        self._control("stop", "-m", "immediate")
        shutil.rmtree(self._dir)

    def _control(self, *arguments: str) -> None:
        self._run("pg_ctl", "-D", str(self._dir / "data"), "-w", *arguments)

    def _run(self, program: str, *arguments: str) -> None:
        subprocess.run(  # type: ignore[call-overload]
            [str(self._bin / program), *arguments], check=True, stdout=subprocess.DEVNULL, cwd=self._dir, **self._user
        )
