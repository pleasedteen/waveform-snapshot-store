"""嵌入式块对象存储。

存储布局（仓库根目录下）::

    blocks/aa/000000000001        不可变块对象，按 sha256 前两个十六进制位分片
    index.log                     追加式块索引：id -> (sha256, 长度)
    versions.log                  追加式版本日志
    manifests/000000000003        不可变版本清单对象
    txn/                          进行中的派生事务
    lock                          进程间互斥锁
    meta.json                     仓库元数据

块对象是内容寻址的：写入前先算 sha256，相同内容只保留一份。对外暴露数字
块 ID（``uint32``，按写入顺序分配），使版本清单可以用紧凑的定长记录表示。
索引只追加、不压缩，因此 GC 只需要删除块文件本身。
"""

import hashlib
import os
import struct
import time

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
    @property
    def next_block_id(self):
        """下一个将分配的块 id（单调水位，只增不减）。"""
        return self._next_block_id

    def sync_next_block_id(self, watermark):
        """用 meta.json 中持久化的块号水位抬高本实例的分配起点。"""
        watermark = int(watermark)
        if watermark > self._next_block_id:
            self._next_block_id = watermark

    def _parse_index(self, data):
        """解析索引字节，重建 ``_hash_to_id`` / ``_id_to_hash`` 与水位。

        解析出的水位与实例既有水位取大，保证索引压缩丢弃旧记录后块号
        也不会被复用。
        """
        if data[:len(INDEX_MAGIC)] != INDEX_MAGIC:
            raise ValueError("块索引魔数不匹配，仓库可能已损坏: %s" % self.index_path)
        hash_to_id = {}
        id_to_hash = {}
        next_id = self._next_block_id
        pos = len(INDEX_MAGIC)
        while pos + INDEX_REC_SIZE <= len(data):
            bid, h, size = INDEX_REC.unpack_from(data, pos)
            hash_to_id[h] = bid
            id_to_hash[bid] = (h, size)
            if bid >= next_id:
                next_id = bid + 1
            pos += INDEX_REC_SIZE
        self._hash_to_id = hash_to_id
        self._id_to_hash = id_to_hash
        self._next_block_id = next_id

    def _load_index(self):
        if not os.path.exists(self.index_path):
            atomic_write(self.index_path, INDEX_MAGIC, durable=self.durable)
            return
        with open(self.index_path, "rb") as f:
            data = f.read()
        self.bytes_read += len(data)
        self._parse_index(data)

    def reload_index(self):
        """从磁盘重新载入块索引。

        长驻的回收进程可能在打开仓库后，目睹多个进程追加块登记、甚至
        其他 GC 压缩索引；每次回收前调用本方法即可拿到最新视图。
        """
        if not os.path.exists(self.index_path):
            return
        with open(self.index_path, "rb") as f:
            data = f.read()
        self.bytes_read += len(data)
        self._parse_index(data)

    def compact_index(self, keep_bids):
        """把 index.log 原子重写为仅包含 ``keep_bids`` 的登记。

        GC 回收后调用：被多轮临时波形占用又删除的块登记不再留在只追加
        索引里，使仓库元数据体积有界。块号水位由 ``meta.json`` 与
        ``_next_block_id`` 的单调性保护，被丢弃的旧块号不会被重新分配。
        """
        out = bytearray(INDEX_MAGIC)
        for bid in sorted(set(keep_bids)):
            digest, size = self._id_to_hash[bid]
            out += INDEX_REC.pack(bid, digest, size)
        atomic_write(self.index_path, bytes(out), durable=self.durable)

    # ------------------------------------------------------------------ 锁
    def lock(self, timeout=5.0):
        """获取进程间排他锁；同进程可重入。

        两个长驻进程轮流写入/回收时，临界区都很短，短暂争用应等待而不是
        立刻失败，因此默认以 10ms 间隔非阻塞轮询最多 ``timeout`` 秒；超时
        仍拿不到锁才抛 :class:`Blocked`（与历史“锁被长期占用即拒绝”的
        语义一致）。传 ``timeout=0`` 可恢复立即失败的行为。
        """
        if self._lock_fd is not None:
            return
        import fcntl

        fd = os.open(self.lock_path, os.O_RDWR | os.O_CREAT, 0o644)
        deadline = time.monotonic() + max(0.0, float(timeout))
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                self._lock_fd = fd
                return
            except OSError:
                if time.monotonic() >= deadline:
                    os.close(fd)
                    raise Blocked("仓库正被另一个写操作占用")
                time.sleep(0.01)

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

    def _append_index_record(self, bid, digest, size):
        with open(self.index_path, "ab") as f:
            f.write(INDEX_REC.pack(bid, digest, int(size)))
            f.flush()
            if self.durable:
                os.fsync(f.fileno())

    def put_block(self, data):
        """写入一个块（内容寻址去重），返回块 id。

        若同一摘要已登记但对象文件已被其他进程的 GC 删除（典型场景：
        长驻写入进程先导入过某临时波形，其块被回收，之后又用同一 4KiB
        内容派生新版），则重建对象文件并补回该块号的索引登记，使引用
        旧块号的新清单仍可逐字节恢复。
        """
        if len(data) > BLOCK_SIZE:
            raise ValueError("块长度超过 %d 字节" % BLOCK_SIZE)
        digest = hashlib.sha256(data).digest()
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
        if existing is not None:
            # 旧块号的登记可能已被索引压缩移除：补写一条登记。
            self._append_index_record(existing, digest, len(data))
            self._id_to_hash[existing] = (digest, len(data))
            return existing
        bid = self._next_block_id
        self._next_block_id += 1
        self._append_index_record(bid, digest, len(data))
        self._hash_to_id[digest] = bid
        self._id_to_hash[bid] = (digest, len(data))
        return bid

    def read_block(self, bid):
        """读取块并校验 sha256 与长度；不可读（缺失/IO 错误/校验失败）时
        统一抛出 KeyError，调用方据此报告不可读区间。"""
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
