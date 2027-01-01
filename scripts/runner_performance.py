"""Run a timing-sensitive check on a dedicated Linux CI host with stable CPU policy."""
from contextlib import ExitStack, contextmanager, suppress
import os
from pathlib import Path
import signal
import subprocess
import sys


def set_governor(control: Path, mode: str) -> None:
    # Only the sysfs write needs elevated privileges. The test runs as the runner.
    subprocess.run(
        ["sudo", "-n", "tee", str(control)],
        input=mode + "\n", text=True, stdout=subprocess.DEVNULL, check=True,
    )


def verify(control: Path, mode: str) -> None:
    if control.read_text().strip() != mode:
        raise RuntimeError(f"CPU governor readback failed at {control}")


def restore(control: Path, previous: str) -> None:
    set_governor(control, previous)
    verify(control, previous)


@contextmanager
def performance(root: Path):
    # A virtual CPU without cpufreq exposes no policies. One policy may control
    # several cores, so use the canonical policy directories once each.
    updates = {}
    for directory in sorted(root.glob("policy[0-9]*")):
        control = directory / "scaling_governor"
        previous = control.read_text().strip()
        if previous == "performance":
            continue
        modes = (directory / "scaling_available_governors").read_text().split()
        if previous not in modes or "performance" not in modes:
            raise RuntimeError(f"unsupported CPU frequency policy at {directory}")
        updates[control] = previous
    with ExitStack() as stack:
        for control, previous in updates.items():
            stack.callback(restore, control, previous)
            set_governor(control, "performance")
            verify(control, "performance")
        yield


def stop_command(process: subprocess.Popen) -> None:
    # Cargo may have spawned the actual workload. Stop the entire private group.
    with suppress(ProcessLookupError):
        os.killpg(process.pid, signal.SIGTERM)
    with suppress(subprocess.TimeoutExpired):
        process.wait(timeout=2)
    # A descendant may still be running even when its launcher has exited.
    with suppress(ProcessLookupError):
        os.killpg(process.pid, signal.SIGKILL)
    process.wait()


def main(command: list[str], root: Path) -> int:
    cancelled = 0

    def cancel(signum, _frame):
        # Never raise in the middle of a governor write, process spawn or cleanup.
        nonlocal cancelled
        cancelled = cancelled or signum

    signal.signal(signal.SIGTERM, cancel)
    signal.signal(signal.SIGINT, cancel)
    status = 0
    with performance(root):
        if not cancelled:
            with subprocess.Popen(command, start_new_session=True) as process:
                while not cancelled:
                    try:
                        status = process.wait(timeout=0.25)
                        break
                    except subprocess.TimeoutExpired:
                        continue
                if cancelled:
                    stop_command(process)
    return 128 + cancelled if cancelled else status


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit("usage: runner_performance.py COMMAND [ARG...]")
    sys.exit(main(sys.argv[1:], Path("/sys/devices/system/cpu/cpufreq")))
