"""嵌入式块对象存储。

存储布局（仓库根目录下）::

    blocks/aa/000000000001        不可变块对象，按 sha256 前两个十六进制位分片
    index.log                     块索引：id -> (sha256, 长度)；写入追加，
                                  GC 后原子压缩为仅含存活块的索引
    versions.log                  只追加的版本日志与墓碑
    manifests/000000000003        不可变版本清单对象
    txn/                          进行中的派生事务
    lock                          进程间互斥锁
    meta.json                     仓库元数据

块对象是内容寻址的：写入前先算 sha256，相同内容只保留一份。对外暴露数字
块 ID（``uint32``，按写入顺序分配），使版本清单可以用紧凑的定长记录表示。
版本日志保持只追加；块索引在 GC 回收后会压缩，以限制长期轮换仓库的元数据
体积，压缩时保留所有存活块的原数字 ID。
"""

import hashlib
import os
import struct

from .errors import Blocked

# 块索引记录：id(uint32) + sha256(32B) + 长度(uint32) = 40 字节
INDEX_REC = struct.Struct(">I32sI")
INDEX_REC_SIZE = INDEX_REC.size
INDEX_MAGIC = b"WSNIDX1\n"

BLOCK_SIZE = 4096
HASH_LEN = 32


def fsync_dir(path):
    """对目录执行 fsync，保证其中的改名/创建操作落盘。"""
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_write(path, data, durable=True):
    """通过临时文件 + rename 原子写入一个文件，可选 fsync。"""
    tmp = path + ".tmp"
    with open(tmp, "wb") as f:
        f.write(data)
        f.flush()
        if durable:
            os.fsync(f.fileno())
    os.rename(tmp, path)
    if durable:
        fsync_dir(os.path.dirname(path) or ".")


class BlockStore:
    """管理块对象、块索引和版本日志的底层存储。"""

    def __init__(self, root, durable=True):
        self.root = os.path.abspath(root)
        self.durable = durable
        self.blocks_dir = os.path.join(self.root, "blocks")
        self.manifests_dir = os.path.join(self.root, "manifests")
        self.txn_dir = os.path.join(self.root, "txn")
        self.index_path = os.path.join(self.root, "index.log")
        self.version_log_path = os.path.join(self.root, "versions.log")
        self.lock_path = os.path.join(self.root, "lock")
        os.makedirs(self.blocks_dir, exist_ok=True)
        os.makedirs(self.manifests_dir, exist_ok=True)
        os.makedirs(self.txn_dir, exist_ok=True)
        # bytes_read 统计“实际读入的仓库正文”字节数，供资源开销测试断言。
        self.bytes_read = 0
        self._lock_fd = None
        # hash(32B) -> 块 id
        self._hash_to_id = {}
        # 块 id -> (hash, 长度)
        self._id_to_hash = {}
        self._next_block_id = 1
        self._load_index()

    # ------------------------------------------------------------------ 初始化
    def _load_index(self):
        if not os.path.exists(self.index_path):
            atomic_write(self.index_path, INDEX_MAGIC, durable=self.durable)
            return
        with open(self.index_path, "rb") as f:
            data = f.read()
        self.bytes_read += len(data)
        pos = len(INDEX_MAGIC)
        if data[:pos] != INDEX_MAGIC:
            raise ValueError("块索引魔数不匹配，仓库可能已损坏: %s" % self.index_path)
        while pos + INDEX_REC_SIZE <= len(data):
            bid, h, size = INDEX_REC.unpack_from(data, pos)
            self._hash_to_id[h] = bid
            self._id_to_hash[bid] = (h, size)
            if bid >= self._next_block_id:
                self._next_block_id = bid + 1
            pos += INDEX_REC_SIZE

    def reload_index(self):
        """从磁盘重新读取块索引。

        长生命周期进程可能在另一个进程执行 GC/索引压缩后仍持有旧缓存；
        在持锁的回收/发布路径上调用本方法，可让块 ID 映射与当前磁盘索引
        一致。索引压缩通过临时文件 + rename 替换，读取方不会看到半份索引。
        """
        self._hash_to_id = {}
        self._id_to_hash = {}
        self._next_block_id = 1
        self._load_index()

    # ------------------------------------------------------------------ 锁
    def lock(self):
        """获取进程间排他锁（非阻塞；同进程可重入）。"""
        if self._lock_fd is not None:
            return
        fd = os.open(self.lock_path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            import fcntl

            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(fd)
            raise Blocked("仓库正被另一个写操作占用")
        self._lock_fd = fd

    def unlock(self):
        if self._lock_fd is None:
            return
        import fcntl

        fcntl.flock(self._lock_fd, fcntl.LOCK_UN)
        os.close(self._lock_fd)
        self._lock_fd = None

    # ------------------------------------------------------------------ 块对象
    def object_path(self, digest):
        """按 sha256 分片返回块文件路径。"""
        return os.path.join(self.blocks_dir, digest.hex()[:2], digest.hex())

    def block_exists(self, digest):
        return os.path.exists(self.object_path(digest))

    def put_block(self, data):
        """写入一个块（内容寻址去重），返回块 id。"""
        if len(data) > BLOCK_SIZE:
            raise ValueError("块长度超过 %d 字节" % BLOCK_SIZE)
        digest = hashlib.sha256(data).digest()
        existing = self._hash_to_id.get(digest)
        if existing is not None and self.block_exists(digest):
            return existing

        # 长生命周期进程的内存索引可能落后于另一个进程刚完成的 GC/索引压缩：
        # 缓存里仍有旧 bid，但块文件和旧索引记录都已被回收。先以磁盘索引为准
        # 对账一次；若内容对应的块已不存在，则作为新块重新分配 ID 并写入。
        if existing is not None:
            self.reload_index()
            existing = self._hash_to_id.get(digest)
            if existing is not None and self.block_exists(digest):
                return existing

        path = self.object_path(digest)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = path + ".tmp"
        with open(tmp, "wb") as f:
            f.write(data)
            f.flush()
            if self.durable:
                os.fsync(f.fileno())
        os.rename(tmp, path)
        if self.durable:
            fsync_dir(os.path.dirname(path))
        bid = self._next_block_id
        self._next_block_id += 1
        with open(self.index_path, "ab") as f:
            f.write(INDEX_REC.pack(bid, digest, len(data)))
            f.flush()
            if self.durable:
                os.fsync(f.fileno())
        self._hash_to_id[digest] = bid
        self._id_to_hash[bid] = (digest, len(data))
        return bid

    def read_block(self, bid):
        """读取块并校验 sha256 与长度；不可读（缺失/IO 错误/校验失败）时
        统一抛出 KeyError，调用方据此报告不可读区间。"""
        try:
            digest, size = self._id_to_hash[bid]
        except KeyError:
            # 长生命周期实例可能在其他进程压缩/追加索引后尚未刷新缓存。
            self.reload_index()
            digest, size = self._id_to_hash[bid]
        path = self.object_path(digest)
        try:
            with open(path, "rb") as f:
                data = f.read()
        except (FileNotFoundError, OSError) as exc:
            raise KeyError(bid) from exc
        self.bytes_read += len(data)
        if len(data) != size or hashlib.sha256(data).digest() != digest:
            raise KeyError(bid)
        return data

    def block_digest(self, bid):
        return self._id_to_hash[bid][0]

    def all_block_ids(self):
        return list(self._id_to_hash.keys())

    def all_block_files(self):
        """枚举磁盘上所有块文件，返回 ``[(path, digest_hex), ...]``。"""
        out = []
        if not os.path.isdir(self.blocks_dir):
            return out
        for dirpath, _dirs, files in os.walk(self.blocks_dir):
            for name in files:
                out.append((os.path.join(dirpath, name), name))
        return out

    def known_digests(self):
        """索引中登记过的全部块 sha256（十六进制）。"""
        return {digest.hex() for digest, _ in self._id_to_hash.values()}

    def remove_block(self, bid):
        digest, _ = self._id_to_hash[bid]
        path = self.object_path(digest)
        try:
            os.remove(path)
        except FileNotFoundError:
            pass

    def compact_index(self, live_bids):
        """把追加式块索引重写为只包含存活块的紧凑索引。

        调用方必须持有仓库写锁，并且已经删除所有非存活块文件。保留下来的
        数字块 ID 不变，因此现有清单中的 ``block_id`` 仍然有效。旧索引通过
        ``index.log.tmp`` + rename 原子替换；崩溃在 rename 前时旧索引仍可用，
        下次 GC 会重新压缩。
        """
        live_bids = set(live_bids)
        records = bytearray(INDEX_MAGIC)
        for bid in sorted(live_bids):
            digest, size = self._id_to_hash[bid]
            records += INDEX_REC.pack(bid, digest, size)
        atomic_write(self.index_path, bytes(records), durable=self.durable)

        self._hash_to_id = {
            digest: bid
            for bid, (digest, _size) in self._id_to_hash.items()
            if bid in live_bids
        }
        self._id_to_hash = {
            bid: value
            for bid, value in self._id_to_hash.items()
            if bid in live_bids
        }
        if live_bids:
            self._next_block_id = max(self._next_block_id, max(live_bids) + 1)

    # ------------------------------------------------------------------ 版本日志
    def append_log(self, record):
        """向版本日志追加一条定长记录并 fsync。"""
        with open(self.version_log_path, "ab") as f:
            f.write(record)
            f.flush()
            if self.durable:
                os.fsync(f.fileno())

    def read_log(self):
        """读取版本日志；末尾不完整记录（崩溃残留）直接忽略。"""
        if not os.path.exists(self.version_log_path):
            return b""
        with open(self.version_log_path, "rb") as f:
            data = f.read()
        self.bytes_read += len(data)
        return data

    # ------------------------------------------------------------------ 清单
    def manifest_path(self, name):
        return os.path.join(self.manifests_dir, name)

    def put_manifest(self, data):
        """内容寻址写入清单对象，返回其文件名（sha256 十六进制）。"""
        name = hashlib.sha256(data).hexdigest()
        atomic_write(self.manifest_path(name), data, durable=self.durable)
        return name

    def read_manifest_file(self, name):
        with open(self.manifest_path(name), "rb") as f:
            data = f.read()
        self.bytes_read += len(data)
        return data

    def manifest_exists(self, name):
        return os.path.exists(self.manifest_path(name))

    def remove_manifest(self, name):
        try:
            os.remove(self.manifest_path(name))
        except FileNotFoundError:
            pass

    def all_manifest_names(self):
        if not os.path.isdir(self.manifests_dir):
            return []
        return [
            n
            for n in os.listdir(self.manifests_dir)
            if not n.endswith(".tmp")
        ]

    # ------------------------------------------------------------------ 杂项
    def reset_read_counter(self):
        self.bytes_read = 0
