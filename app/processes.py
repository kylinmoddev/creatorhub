"""Lifecycle helpers for child processes owned by this application only."""
import os
import signal
import shutil
import subprocess


def private_file_opener(path, flags):
    return os.open(path, flags, 0o600)


def copy_private_default(source, destination):
    """Create a default configuration without overwriting an existing file."""
    with source.open("rb") as source_file:
        try:
            output = open(destination, "xb", opener=private_file_opener)
        except FileExistsError:
            return False
        try:
            with output:
                shutil.copyfileobj(source_file, output)
        except OSError:
            destination.unlink(missing_ok=True)
            raise
    return True


def lock_file(path):
    """Hold a non-blocking exclusive lock until the returned handle is closed."""
    handle = path.open("a+b")
    try:
        handle.seek(0)
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        handle.close()
        raise
    return handle


def child_options():
    if os.name == "nt":
        return {"creationflags": subprocess.CREATE_NO_WINDOW}
    return {"start_new_session": True}


def terminate_owned(process):
    if process.poll() is not None:
        return
    if os.name == "nt":
        try:
            result = subprocess.run(["taskkill", "/PID", str(process.pid), "/T", "/F"],
                           capture_output=True, creationflags=subprocess.CREATE_NO_WINDOW,
                           timeout=15, check=False)
            if result.returncode and process.poll() is None:
                process.kill()
        except subprocess.TimeoutExpired:
            process.kill()
    else:
        try:
            if os.getpgid(process.pid) == process.pid:
                os.killpg(process.pid, signal.SIGTERM)
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    pass
                finally:
                    # A driver may exit before its browser children do.
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
            else:
                process.terminate()
        except ProcessLookupError:
            pass
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)
