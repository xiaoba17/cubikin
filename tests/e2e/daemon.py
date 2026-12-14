"""Run independent CLI processes against an isolated daemon and a real KVM Guest."""
import os
from pathlib import Path
import shutil
import signal
import subprocess
import tempfile
import time


def main():
    binary = Path(os.environ.get("CUBIKIN_BIN_DIR", "bin")).resolve()
    template = Path(os.environ["CUBIKIN_KVM_ROOT"]) / "templates/busybox.img"
    with tempfile.TemporaryDirectory(prefix="cubikin-e2e-") as work:
        root = Path(work) / "data"
        (root / "templates").mkdir(parents=True)
        shutil.copyfile(template, root / "templates/busybox.img")
        vm_tmp = Path(work) / "vmm"
        vm_tmp.mkdir()
        env = dict(os.environ, CUBIKIN_SOCKET=str(Path(work) / "daemon.sock"), TMPDIR=str(vm_tmp))
        def launch():
            return subprocess.Popen(
                [binary / "cubikind", "-root", root, "-kernel", env["CUBIKIN_KERNEL"],
                 "-vmm", env["CUBIKIN_VMM"]], env=env)
        daemon = launch()
        clients = []

        def cli(*args, check=True):
            return subprocess.run([binary / "cubikin", *args], env=env,
                                  capture_output=True, timeout=70, check=check)

        def start_tree(instance, label):
            script = (
                f'read p rest </proc/self/stat; echo "$p" >/{label}-parent; '
                f"/bin/sh -c 'read c rest </proc/self/stat; echo \"$c\" >/{label}-child; "
                "exec /bin/busybox sleep 180' & wait")
            proc = subprocess.Popen([binary / "cubikin", "exec", instance, "--",
                                     "/bin/sh", "-c", script], env=env)
            clients.append(proc)
            cli("exec", instance, "--", "/bin/sh", "-ec",
                f'while [ ! -s /{label}-child ]; do /bin/busybox sleep 0.02; done; '
                f'read p </{label}-parent; read c </{label}-child; '
                'test -d /proc/$p && test -d /proc/$c')
            return proc

        def wait_daemon():
            deadline = time.monotonic() + 10
            while cli("list", check=False).returncode:
                if daemon.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError("daemon failed to start")
                time.sleep(0.05)

        try:
            wait_daemon()
            instance = cli("create", "-template", "busybox").stdout.decode().strip()
            assert instance and instance.encode() in cli("list").stdout
            denied = cli("create", check=False)
            assert denied.returncode != 0 and b"insufficient budget" in denied.stderr
            cli("exec", instance, "--", "/bin/sh", "-ec", "echo shared >/greeting")
            assert cli("exec", instance, "--", "/bin/busybox", "cat", "/greeting").stdout == b"shared\n"
            result = cli("exec", instance, "--", "/bin/sh", "-c",
                         r"printf '\377'; echo guest-err >&2; exit 7", check=False)
            assert (result.returncode, result.stdout, result.stderr) == (7, b"\xff", b"guest-err\n")
            print("PASS: separate clients share a guest, budget enforced, binary output and exit code preserved")

            cli("snapshot", instance, "seed")
            cli("exec", instance, "--", "/bin/sh", "-ec", "echo after >/greeting")
            cli("pause", instance)
            assert b"Paused" in cli("list").stdout
            assert len(cli("snapshots").stdout.splitlines()) == 2
            daemon.kill()
            assert daemon.wait(timeout=10) == -signal.SIGKILL
            daemon = launch()
            wait_daemon()
            assert instance.encode() in cli("list").stdout
            assert b"seed" in cli("snapshots").stdout
            assert cli("create", check=False).returncode != 0
            cli("resume", instance)
            assert cli("exec", instance, "--", "/bin/busybox", "cat", "/greeting").stdout == b"after\n"
            print("PASS: pause and resume preserve the source's private changes")

            proc = start_tree(instance, "cancel")
            proc.send_signal(signal.SIGINT)
            assert proc.wait(timeout=10) == 130
            cli("exec", instance, "--", "/bin/sh", "-ec",
                'read p </cancel-parent; read c </cancel-child; '
                'while [ -d /proc/$p ] || [ -d /proc/$c ]; do /bin/busybox sleep 0.02; done')
            print("PASS: SIGINT cancels the guest process tree; the same guest remains usable")

            active = start_tree(instance, "destroy")
            racing = start_tree(instance, "race")
            destroy = subprocess.Popen([binary / "cubikin", "destroy", instance], env=env)
            clients.append(destroy)
            racing.send_signal(signal.SIGINT)
            assert destroy.wait(timeout=30) == 0
            assert active.wait(timeout=10) != 0 and racing.wait(timeout=10) != 0
            assert instance.encode() not in cli("list").stdout
            cli("destroy", instance)
            assert not any(vm_tmp.iterdir()) and not any((root / "volumes").iterdir())
            print("PASS: concurrent cancel/destroy releases jobs, VMM directory and disk")

            cli("pool", "-snapshot", "seed", "warm")
            deadline = time.monotonic() + 60
            while b"1/1" not in cli("pools").stdout:
                assert time.monotonic() < deadline
                time.sleep(0.05)
            assert len(cli("list").stdout.splitlines()) == 1
            next_id = cli("clone", "-wait", "seed").stdout.decode().strip()
            assert next_id and next_id != instance
            cli("delete-pool", "warm")
            cli("delete-snapshot", "seed")
            assert not any((root / "snapshots").iterdir())
            assert cli("exec", next_id, "--", "/bin/busybox", "cat", "/greeting").stdout == b"shared\n"
            print("PASS: clone survives source and snapshot deletion")
            active = start_tree(next_id, "shutdown")
            daemon.terminate()
            assert daemon.wait(timeout=45) == 0 and active.wait(timeout=10) != 0
            assert not Path(env["CUBIKIN_SOCKET"]).exists()
            assert not any(vm_tmp.iterdir()) and not any((root / "volumes").iterdir())
            print("PASS: budget reused; SIGTERM reaps an active sandbox and removes the socket")
        finally:
            if daemon.poll() is None:
                daemon.terminate()
                daemon.wait(timeout=50)
            for proc in clients:
                if proc.poll() is None:
                    proc.kill()
                proc.wait()


if __name__ == "__main__":
    main()
