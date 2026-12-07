"""The pyfuse3 adapter must turn any failure of a request into an errno, never
let it escape: an exception leaving a handler ends pyfuse3.main and unmounts
the whole filesystem."""

import concurrent.futures
import errno

import pytest

pyfuse3 = pytest.importorskip("pyfuse3")
trio = pytest.importorskip("trio")

from tgfs.mount import TgfsOperations  # noqa: E402


class _Core:
    def __init__(self, exc):
        self.exc = exc

    def read(self, fh, off, size):
        raise self.exc


@pytest.mark.parametrize(
    "exc, code",
    [
        (OSError(errno.ENOENT, "gone"), errno.ENOENT),
        (concurrent.futures.CancelledError(), errno.EIO),  # cancelled download
        (RuntimeError("telegram hiccup"), errno.EIO),
    ],
)
def test_read_failure_becomes_fuse_error(exc, code):
    ops = TgfsOperations(_Core(exc))

    async def go():
        with pytest.raises(pyfuse3.FUSEError) as ei:
            await ops.read(1, 0, 10)
        return ei.value.errno

    assert trio.run(go) == code
