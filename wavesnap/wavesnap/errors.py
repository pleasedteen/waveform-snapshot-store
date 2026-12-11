"""wavesnap 异常类型。"""


class WavesnapError(Exception):
    """所有 wavesnap 异常的基类。"""


class NotFound(WavesnapError):
    """请求的版本、事务或区间不存在。"""


class CorruptionError(WavesnapError):
    """读取的数据引用了不可读（缺失或校验失败）的块。

    bad_ranges 中给出受影响的逻辑字节区间 ``(start, end)`` 列表（半开区间，
    按起点排序、相邻区间已合并）。
    """

    def __init__(self, message, bad_ranges):
        super().__init__(message)
        self.bad_ranges = [(int(s), int(e)) for s, e in bad_ranges]


class TransactionClosed(WavesnapError):
    """事务已经提交或中止，不能再继续操作。"""


class LeaseExpired(WavesnapError):
    """事务租约过期，事务可能已被另一个进程回收。"""


class InvalidEdit(WavesnapError):
    """修订操作的位置或长度非法。"""


class Blocked(WavesnapError):
    """仓库锁正被另一个进程持有。"""


class BackupError(WavesnapError):
    """备份/恢复操作失败（缺少全备、目标非空、记录损坏等）。"""
