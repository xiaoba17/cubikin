"""Exercise actual daemon crash recovery on Linux with a stand-in VMM process."""
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time


def wait_for(ready):
    deadline = time.monotonic() + 10
    while not ready():
        if time.monotonic() >= deadline:
            raise TimeoutError("daemon did not converge")
        time.sleep(0.025)


def main():
    binary = Path(os.environ.get("CUBIKIN_BIN_DIR", "bin")).resolve()
    with tempfile.TemporaryDirectory(prefix="ck-") as tmp:
        root = Path(tmp)
        (root / "templates").mkdir()
        (root / "templates/busybox.img").write_bytes(b"fixture")
        keep = root / "volumes/unmanaged/rootfs.img"
        keep.parent.mkdir(parents=True)
        keep.write_bytes(b"unmanaged")
        pidfile = root / "pid"
        vmm = root / "standin"
        vmm.write_text("""#!/bin/sh
echo $$ > "$PIDFILE"
if test -f "$PIDFILE.ready"; then
    for arg do
        case "$arg" in
            file=*) serial=${arg#file=} ;;
            *cubikin.id=*) id=${arg##*cubikin.id=} ;;
        esac
    done
    echo "CUBIKIN_READY $id kernel=fixture root_write=ok" > "$serial"
fi
exec sleep 60
""")
        vmm.chmod(0o700)
        env = dict(os.environ, PIDFILE=str(pidfile), CUBIKIN_SOCKET=str(root / "daemon.sock"))
        args = [binary / "cubikind", "-root", root, "-kernel", vmm, "-vmm", vmm]

        def running():
            return subprocess.run([binary / "cubikin", "list"], env=env,
                                  timeout=2, capture_output=True).returncode == 0

        def cli(*cmd):
            return subprocess.run([binary / "cubikin", *cmd], env=env, timeout=5,
                                  capture_output=True, text=True, check=True).stdout

        def start():
            return subprocess.Popen(args, env=env)

        daemon = start()
        create = None
        try:
            wait_for(running)
            create = subprocess.Popen([binary / "cubikin", "create"], env=env,
                                      stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            wait_for(lambda: pidfile.exists() and pidfile.read_text().strip())
            pid = int(pidfile.read_text())
            assert len(list((root / "volumes").iterdir())) == 2
            duplicate = subprocess.run(args, env=env, timeout=5, capture_output=True)
            assert duplicate.returncode != 0 and b"lock storage root" in duplicate.stderr
            daemon.kill()
            daemon.wait(timeout=5)
            assert create.wait(timeout=5) != 0
            stat = Path(f"/proc/{pid}/stat")

            def exited():
                try:
                    return stat.read_text().split()[2] == "Z"
                except FileNotFoundError:
                    return True

            wait_for(exited)
            daemon = start()
            wait_for(running)
            assert list((root / "volumes").iterdir()) == [keep.parent]
            assert keep.read_bytes() == b"unmanaged"
            # A serial readiness marker lets us exercise the host process
            # monitor. The stand-in never boots a guest or handles guest jobs.
            (root / "pid.ready").touch()
            instance = cli("create").strip()
            assert instance and "Running" in cli("list")
            os.kill(int(pidfile.read_text()), signal.SIGKILL)
            wait_for(lambda: "Exited" in cli("list"))
            assert (root / "volumes" / instance).is_dir()
            cli("destroy", instance)
            assert not (root / "volumes" / instance).exists()

            cli("pool", "warm")
            wait_for(lambda: "1/1" in cli("pools"))
            old = int(pidfile.read_text())
            os.kill(old, signal.SIGKILL)
            wait_for(lambda: pidfile.read_text().strip() not in ("", str(old))
                     and "1/1" in cli("pools"))
            replacement = int(pidfile.read_text())
            instance = cli("create", "-wait").strip()
            assert instance and replacement == int(pidfile.read_text())
            cli("delete-pool", "warm")
            cli("destroy", instance)
            assert list((root / "volumes").iterdir()) == [keep.parent]
            print("PASS unexpected child exit, idle replacement, single-use handoff")
            daemon.terminate()
            assert daemon.wait(timeout=10) == 0
            assert not Path(env["CUBIKIN_SOCKET"]).exists()
            print("PASS daemon SIGKILL, child exit, root lock, stale socket, owned-only cleanup")
        finally:
            if daemon.poll() is None:
                daemon.kill()
                daemon.wait()
            if create is not None:
                create.communicate(timeout=5)


if __name__ == "__main__":
    main()
