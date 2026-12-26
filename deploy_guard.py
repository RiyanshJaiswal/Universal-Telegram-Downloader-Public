"""Linux cross-process deployment lease. Never replace or unlink the lock inode."""
import os
from pathlib import Path

try:
    import fcntl
except ImportError:
    fcntl = None


class DeployGuard:
    def __init__(self, root):
        self.path = Path(root) / ".utd-runtime-v1.lock"

    def initialize(self):
        if fcntl is None:
            return
        fd = os.open(self.path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o644)
        os.close(fd)

    def acquire(self):
        """Return an fd holding a shared lease, or None if deployment owns it."""
        if fcntl is None:
            return -1  # Local non-Linux runs do not support automatic deployment.
        fd = os.open(self.path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(fd)
            return None
        except BaseException:
            os.close(fd)
            raise
        return fd

    @staticmethod
    def release(fd):
        if fd is not None and fd >= 0:
            os.close(fd)
