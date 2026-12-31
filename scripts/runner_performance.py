"""Run a timing-sensitive check on a dedicated Linux CI host with stable CPU policy."""
from contextlib import ExitStack, contextmanager
from pathlib import Path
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
            set_governor(control, "performance")
            stack.callback(restore, control, previous)
            verify(control, "performance")
        yield


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit("usage: runner_performance.py COMMAND [ARG...]")
    with performance(Path("/sys/devices/system/cpu/cpufreq")):
        result = subprocess.run(sys.argv[1:], check=False)
    sys.exit(result.returncode)
