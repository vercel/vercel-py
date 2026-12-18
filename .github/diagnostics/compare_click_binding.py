"""Disposable control: make the observed, otherwise intermittent, DLL denial deterministic."""
import importlib.metadata
import os
import re
import subprocess
import sys
import sysconfig
from pathlib import Path

assert sys.platform == "win32" and sys.version_info[:2] == (3, 12)
site = Path(sysconfig.get_path("purelib"))
(site / "_vercel_celery_shell32_control.py").write_text(
    '''import os
import sys


def deny_shell32(event, args):
    if event == "ctypes.dlopen" and str(args[0]).lower().endswith(("shell32", "shell32.dll")):
        with open(os.environ.get("CELERY_PROBE_EVENTS", os.devnull), "a", encoding="utf-8") as log:
            log.write("shell32\\n")
        raise OSError("Controlled shell32 load failure")


if os.environ.get("CELERY_PROBE_DENY_SHELL32") == "1":
    sys.addaudithook(deny_shell32)
''',
    encoding="utf-8",
)
(site / "_vercel_celery_shell32_control.pth").write_text(
    "import _vercel_celery_shell32_control\n", encoding="utf-8"
)
events = Path(os.environ["RUNNER_TEMP"]) / "celery-shell32-events.txt"
events.touch(exist_ok=False)
collector = Path(sysconfig.get_path("scripts")) / "ggt.exe"
kwargs = dict(
    cwd="integrations/vercel-celery",
    env={**os.environ, "CELERY_PROBE_DENY_SHELL32": "1", "CELERY_PROBE_EVENTS": str(events)},
    stderr=subprocess.STDOUT,
    stdout=subprocess.PIPE,
    text=True,
)
print(f"Control: Click {importlib.metadata.version('click')}, Celery {importlib.metadata.version('celery')}", flush=True)
control = subprocess.run([collector, "--list", "."], **kwargs)
print(control.stdout, flush=True)
assert control.returncode and "shell32" in events.read_text(encoding="utf-8")
events.write_text("", encoding="utf-8")
assert "ImportError: cannot import name 'Celery'" in control.stdout
source = site / "click" / "_winconsole.py"
code = source.read_text(encoding="utf-8")
clean, count = re.subn(r'^CommandLineToArgvW = .*?\n\)\n', '', code, count=1, flags=re.M | re.S)
assert count == 1 and "windll.shell32" not in clean
replacement = source.with_suffix(".tmp")
replacement.write_text(clean, encoding="utf-8")
replacement.replace(source)
for cache in source.parent.glob("__pycache__/_winconsole.*.pyc"):
    cache.unlink()
print("Patched: removed the unused CommandLineToArgvW binding", flush=True)
patched = subprocess.run([collector, "--list", "."], **kwargs)
if patched.returncode or patched.stdout.count("tests.integration.test_celery_vqs_worker::") != 6:
    print(patched.stdout, flush=True)
    raise SystemExit("Expected six worker cases on the real collector")
assert not events.read_text(encoding="utf-8")
print("Patched under the same fault: all six worker cases collected", flush=True)
