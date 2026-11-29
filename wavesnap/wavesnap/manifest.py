"""版本清单（manifest）的二进制编解码。

清单是不可变对象，描述一个版本的逻辑波形由哪些块按什么顺序拼成。当前
格式 v2::

    magic(8B) = b"WSNMAN2\\n"
    version(uint32, 大端)            版本号
    length(uint64)                   逻辑波形总字节数
    parent(uint32)                   父版本号，0 表示初版
    flags(uint32)                    bit0 = 该版本由 trim 剪除坏区间生成
    sha256(32B)                      整份清单字节（不含本字段）的校验和
    entries: 重复 N 次 entry         block_id(uint32) + seg_len(u16) + src_off(u16)

每条 entry 表示逻辑流中连续的一段：块 ``block_id`` 中从 ``src_off`` 开始的
``seg_len`` 字节。允许非块对齐、非整块的分段，这样插入/删除少量字节时不
必把整条逻辑流重新分块，且不可读块可以原样保留在派生版本中（无需读回）。

为兼容旧仓库，``WSNMAN1`` 格式（entry 只有 ``block_id(uint32) +
seg_len(uint32)``，隐含 ``src_off == 0``）仍然可读；:func:`pack` 写 v2。
"""

import hashlib
import struct

from .blockstore import BLOCK_SIZE, HASH_LEN

MAGIC_V1 = b"WSNMAN1\n"
MAGIC_V2 = b"WSNMAN2\n"
MAGIC = MAGIC_V2
HEADER = struct.Struct(">8sIQII32s")
ENTRY_V1 = struct.Struct(">II")
ENTRY_V2 = struct.Struct(">IHH")
FLAG_TRIMMED = 1


def _norm_entries(entries):
    """把 2 元或 3 元 entry 统一规范成 ``(block_id, seg_len, src_off)``。"""
    out = []
    for entry in entries:
        if len(entry) == 2:
            bid, seg_len = entry
            src_off = 0
        else:
            bid, seg_len, src_off = entry
        out.append((int(bid), int(seg_len), int(src_off)))
    return out


def _pack_with(magic, entry_struct, version, length, parent, entries, flags):
    body = bytearray()
    body += HEADER.pack(
        magic, version, length, parent, flags, b"\x00" * HASH_LEN
    )
    for bid, seg_len, src_off in _norm_entries(entries):
        if seg_len <= 0 or seg_len > 0xFFFF or src_off < 0 or src_off > 0xFFFF:
            raise ValueError(
                "清单分段非法: block=%d len=%d src_off=%d"
                % (bid, seg_len, src_off)
            )
        if entry_struct is ENTRY_V1:
            body += ENTRY_V1.pack(bid, seg_len)
        else:
            body += ENTRY_V2.pack(bid, seg_len, src_off)
    digest = hashlib.sha256(bytes(body)).digest()
    # 头部最后 32 字节即校验和占位，直接回填。
    body[HEADER.size - HASH_LEN:HEADER.size] = digest
    return bytes(body)


def pack(version, length, parent, entries, flags=0):
    """entries: ``[(block_id, segment_length[, src_off]), ...]``，返回 v2 清单字节。"""
    return _pack_with(
        MAGIC_V2, ENTRY_V2, version, length, parent, entries, flags
    )


def pack_legacy(version, length, parent, entries, flags=0):
    """按旧 ``WSNMAN1`` 格式编码清单（供测试/迁移工具使用）。

    旧格式无法表达 ``src_off``，因此只接受整块（或 ``src_off == 0``）的
    分段；非法分段会抛 :class:`ValueError`。
    """
    for bid, seg_len, src_off in _norm_entries(entries):
        if src_off != 0:
            raise ValueError("旧格式清单不支持非零 src_off（block=%d）" % bid)
    return _pack_with(
        MAGIC_V1, ENTRY_V1, version, length, parent, entries, flags
    )


class Manifest:
    def __init__(self, version, length, parent, entries, flags=0, digest=None):
        self.version = version
        self.length = length
        self.parent = parent
        self.entries = _norm_entries(entries)
        self.flags = flags
        self.digest = digest

    @property
    def is_trimmed(self):
        return bool(self.flags & FLAG_TRIMMED)

    def block_ids(self):
        return [bid for bid, _seg_len, _src_off in self.entries]

    def __repr__(self):
        return "Manifest(v%d, %d bytes, parent=%s, %d segments)" % (
            self.version,
            self.length,
            self.parent if self.parent else None,
            len(self.entries),
        )


def unpack(data):
    if len(data) < HEADER.size:
        raise ValueError("版本清单魔数不匹配")
    magic = data[:8]
    if magic == MAGIC_V1:
        entry_struct = ENTRY_V1
    elif magic == MAGIC_V2:
        entry_struct = ENTRY_V2
    else:
        raise ValueError("版本清单魔数不匹配")
    _magic, version, length, parent, flags, digest = HEADER.unpack_from(data, 0)
    want = hashlib.sha256(data[: HEADER.size - HASH_LEN]
                          + b"\x00" * HASH_LEN
                          + data[HEADER.size:]).digest()
    if want != digest:
        raise ValueError("版本清单校验和不匹配（清单对象本身已损坏）")
    entries = []
    pos = HEADER.size
    while pos + entry_struct.size <= len(data):
        if entry_struct is ENTRY_V2:
            bid, seg_len, src_off = entry_struct.unpack_from(data, pos)
        else:
            bid, seg_len = entry_struct.unpack_from(data, pos)
            src_off = 0
        entries.append((bid, seg_len, src_off))
        pos += entry_struct.size
    if pos != len(data):
        raise ValueError("版本清单尾部存在多余字节")
    total = sum(seg_len for _, seg_len, _src_off in entries)
    if total != length:
        raise ValueError("版本清单各段长度之和与声明长度不一致")
    return Manifest(version, length, parent, entries, flags, digest)


def entry_byte_span(entries):
    """返回每个 entry 对应的逻辑字节区间 ``[(start, end), ...]``。"""
    spans = []
    off = 0
    for _bid, seg_len, _src_off in entries:
        spans.append((off, off + seg_len))
        off += seg_len
    return spans


def entries_covering(entries, start, end):
    """返回与逻辑区间 [start, end) 相交的 entry：
    ``[(index, block_id, seg_len, src_off, seg_start, seg_end), ...]``。
    """
    out = []
    off = 0
    for i, (bid, seg_len, src_off) in enumerate(entries):
        seg_start, seg_end = off, off + seg_len
        if seg_end > start and seg_start < end:
            out.append((i, bid, seg_len, src_off, seg_start, seg_end))
        off = seg_end
    return out


def iter_full_blocks(entries):
    """遍历完整 4 KiB 整块引用，供快速路径使用。"""
    for bid, seg_len, src_off in entries:
        if seg_len == BLOCK_SIZE and src_off == 0:
            yield bid
