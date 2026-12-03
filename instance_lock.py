"""Exclusive collection ownership for a local SQLite database."""

import errno
import os
from contextlib import contextmanager

import storage


class CollectionLockError(RuntimeError):
    pass


@contextmanager
def collection_instance(path=None):
    database = (path or storage.DB).resolve()
    try:
        stat = database.stat()
    except FileNotFoundError:
        pass
    else:
        if stat.st_nlink > 1:
            raise CollectionLockError("采集数据库存在硬链接，不能为同一文件确定唯一锁路径")
    lock_path = database.with_name(database.name + ".collector.lock")
    try:
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        handle = lock_path.open("a+b")
    except OSError as exc:
        raise CollectionLockError("无法打开数据库采集锁，请检查本机目录权限") from exc
    with handle:
        try:
            if os.name == "nt":
                import msvcrt

                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                raise CollectionLockError("该数据库已有采集或投递实例") from exc
            raise CollectionLockError("无法获取数据库采集锁") from exc
        # Closing the handle releases the OS lock. The lock file must stay in place.
        yield
