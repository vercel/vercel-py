import importlib.metadata
import sysconfig
from pathlib import Path

site = Path(sysconfig.get_path("purelib"))
source = site / "click" / "_winconsole.py"
code = source.read_text(encoding="utf-8")
binding = '''CommandLineToArgvW = WINFUNCTYPE(POINTER(LPWSTR), LPCWSTR, POINTER(c_int))(
    ("CommandLineToArgvW", windll.shell32)
)
'''
if "windll.shell32" in code:
    assert code.count(binding) == 1 and code.count("from ctypes.wintypes import LPCWSTR\n") == 1
    clean = code.replace(binding, "").replace("from ctypes.wintypes import LPCWSTR\n", "")
    assert "windll.shell32" not in clean and "CommandLineToArgvW" not in clean
    replacement = source.with_suffix(".tmp")
    replacement.write_text(clean, encoding="utf-8")
    replacement.replace(source)
    for cache in source.parent.glob("__pycache__/_winconsole.*.pyc"):
        cache.unlink()
else:
    assert "CommandLineToArgvW" not in code and "from ctypes.wintypes import LPCWSTR\n" not in code
print(f"Using Click {importlib.metadata.version('click')} without the eager shell32 binding", flush=True)
