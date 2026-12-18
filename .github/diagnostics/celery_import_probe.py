"""Temporary diagnostics for the actual ggt collector on Windows."""
import os
import sys


def install():
    path = os.environ.get('CELERY_PROBE_LOG')
    if not path or not any(os.path.basename(arg).lower() in ('ggt', 'ggt.exe') for arg in sys.orig_argv):
        return

    monitoring = sys.monitoring
    monitor = 4
    monitoring.use_tool_id(monitor, 'celery import diagnostic')

    def record(message):
        with open(path, 'a', encoding='utf-8') as log:
            log.write(f'pid={os.getpid()} {message}\n')

    def relevant(code):
        return code.co_name == '<module>' and code.co_filename.endswith('test_celery_vqs_worker.py')

    def start(code, offset):
        if relevant(code):
            module = sys.modules.get('celery')
            record(f'worker module starts; celery={module!r} type={type(module)!r}')
        return monitoring.DISABLE

    def unwind(code, offset, exc):
        worker_failure = relevant(code) and isinstance(exc, ImportError)
        if code.co_name == '__getattr__' and code.co_filename.endswith(os.path.join('celery', 'local.py')):
            frame = sys._getframe(1)
            if frame.f_locals.get('name') != 'Celery':
                return
        elif not relevant(code):
            return
        causes = []
        cause = exc.__context__
        while cause is not None:
            causes.append(f'{type(cause).__name__}: {cause!r}, winerror={getattr(cause, "winerror", None)}')
            cause = cause.__context__
        frames = []
        tb = exc.__traceback__
        while tb:
            frames.append(f'{tb.tb_frame.f_code.co_filename}:{tb.tb_lineno} ({tb.tb_frame.f_code.co_name})')
            tb = tb.tb_next
        module = sys.modules.get('celery')
        record(f'{code.co_filename}:{code.co_name} unwound: {type(exc).__name__}: {exc}; '
               f'celery={module!r} type={type(module)!r}\n' + '\n'.join(frames + causes))
        if worker_failure:
            from ctypes import WinDLL
            for name, options in [('shell32', {}), ('shell32.dll', {'winmode': 0x800})]:
                try:
                    WinDLL(name, **options)
                except OSError as error:
                    record(f'after failure: load {name}: {error!r}, winerror={error.winerror}')
                else:
                    record(f'after failure: load {name} succeeded')

    if any('celery' in arg for arg in sys.orig_argv) or os.getcwd().lower().endswith('vercel-celery'):
        record(f'installed: {sys.version} cwd={os.getcwd()} argv={sys.orig_argv}')
    monitoring.register_callback(monitor, monitoring.events.PY_START, start)
    monitoring.register_callback(monitor, monitoring.events.PY_UNWIND, unwind)
    monitoring.set_events(monitor, monitoring.events.PY_START | monitoring.events.PY_UNWIND)


install()
