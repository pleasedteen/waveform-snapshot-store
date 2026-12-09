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

from .errors import Blocked

# 块索引记录：id(uint32) + sha256(32B) + 长度(uint32) = 40 字节
INDEX_REC = struct.Struct(">I32sI")
INDEX_REC_SIZE = INDEX_REC.size
INDEX_MAGIC = b"WSNIDX1\n"

BLOCK_SIZE = 4096
HASH_LEN = 32
# 版本日志定长记录大小（见 repo.LOG_REC：u8 + u32 + u64 + u32 + 32B）。
# 在此本地定义以避免 blockstore -> repo 的循环导入，二者必须保持一致。
LOG_REC_SIZE = 1 + 4 + 8 + 4 + 32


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
        self._ingest_index(self._read_index_bytes())

    def _read_index_bytes(self):
        with open(self.index_path, "rb") as f:
            data = f.read()
        self.bytes_read += len(data)
        return data

    def _ingest_index(self, data):
        """把索引字节并入内存映射（可安全重复调用）。

        索引只追加、记录幂等：同一 hash 对应同一 id；以 max 推进块 id 水位，
        因此长事务等待后重读索引不会破坏已有映射，只会补上其他进程新写入的
        块，并纠正本进程过期的 _next_block_id。
        """
        pos = len(INDEX_MAGIC)
        if data[:pos] != INDEX_MAGIC:
            raise ValueError("块索引魔数不匹配，仓库可能已损坏: %s" % self.index_path)
        while pos + INDEX_REC_SIZE <= len(data):
            bid, h, size = INDEX_REC.unpack_from(data, pos)
            self._hash_to_id.setdefault(h, bid)
            self._id_to_hash.setdefault(bid, (h, size))
            if bid >= self._next_block_id:
                self._next_block_id = bid + 1
            pos += INDEX_REC_SIZE

    def reload_index_locked(self):
        """持锁重读块索引。

        长事务等待期间其他进程可能已追加块记录并推进块 id 水位；写入新块前
        必须以磁盘索引为准，否则会分配出已被占用的块 id，冲掉并发版本引用
        的内容寻址块。
        """
        if os.path.exists(self.index_path):
            self._ingest_index(self._read_index_bytes())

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
        if existing is not None:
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
        self._append_index_record(INDEX_REC.pack(bid, digest, len(data)))
        self._hash_to_id[digest] = bid
        self._id_to_hash[bid] = (digest, len(data))
        return bid

    def _append_index_record(self, payload):
        """向块索引追加定长记录；追加前先截断崩溃残留的不完整尾记录。

        与版本日志同理：若上次写在中途被强制终止，索引尾部可能有不足一条
        记录的残留字节，直接在其后追加会让后续记录错位。调用方持有仓库锁。
        """
        if os.path.exists(self.index_path):
            size = os.path.getsize(self.index_path)
            # 索引文件以 8 字节魔数开头，其后才是定长记录。
            body = size - len(INDEX_MAGIC)
            if body > 0 and body % INDEX_REC_SIZE != 0:
                valid = len(INDEX_MAGIC) + (body // INDEX_REC_SIZE) * INDEX_REC_SIZE
                with open(self.index_path, "r+b") as f:
                    f.truncate(valid)
                    f.flush()
                    if self.durable:
                        os.fsync(f.fileno())
        with open(self.index_path, "ab") as f:
            f.write(payload)
            f.flush()
            if self.durable:
                os.fsync(f.fileno())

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
        """向版本日志追加一条定长记录并 fsync。

        强制终止可能在一次写中途发生，日志尾部留下不完整记录。重放会忽略
        它，但如果直接在其后追加，新记录会落在非整数倍记录边界上，之后再
        重放就会跨边界解析出被污染的字段。因此追加前先把尾部截断到最近的
        完整记录边界（调用方持有仓库锁，且定长记录天然自描述，截断安全）。
        """
        if os.path.exists(self.version_log_path):
            size = os.path.getsize(self.version_log_path)
            valid = (size // LOG_REC_SIZE) * LOG_REC_SIZE
            if valid != size:
                with open(self.version_log_path, "r+b") as f:
                    f.truncate(valid)
                    f.flush()
                    if self.durable:
                        os.fsync(f.fileno())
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
