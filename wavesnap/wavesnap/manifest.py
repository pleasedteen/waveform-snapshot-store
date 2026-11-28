"""版本清单（manifest）的二进制编解码。

清单是不可变对象，描述一个版本的逻辑波形由哪些块按什么顺序拼成::

    magic(8B) = b"WSNMAN1\n"
    version(uint32, 大端)            版本号
    length(uint64)                   逻辑波形总字节数
    parent(uint32)                   父版本号，0 表示初版
    flags(uint32)                    bit0 = 该版本由 trim 剪除坏区间生成
    sha256(32B)                      整份清单字节（不含本字段）的校验和
    entries: 重复 N 次 entry         block_id(uint32) + length(uint32)

每条 entry 表示逻辑流中连续的一段：块 ``block_id`` 的前 ``length`` 字节。
除最后一段外 length 都等于块大小 4096。
"""

import hashlib
import struct

from .blockstore import BLOCK_SIZE, HASH_LEN

MAGIC = b"WSNMAN1\n"
HEADER = struct.Struct(">8sIQII32s")
ENTRY = struct.Struct(">II")
FLAG_TRIMMED = 1


def pack(version, length, parent, entries, flags=0):
    """entries: ``[(block_id, segment_length), ...]``，返回清单字节。"""
    body = bytearray()
    body += HEADER.pack(
        MAGIC, version, length, parent, flags, b"\x00" * HASH_LEN
    )
    for bid, seg_len in entries:
        body += ENTRY.pack(bid, seg_len)
    digest = hashlib.sha256(bytes(body)).digest()
    # 头部最后 32 字节即校验和占位，直接回填。
    body[HEADER.size - HASH_LEN:HEADER.size] = digest
    return bytes(body)


class Manifest:
    def __init__(self, version, length, parent, entries, flags=0, digest=None):
        self.version = version
        self.length = length
        self.parent = parent
        self.entries = list(entries)
        self.flags = flags
        self.digest = digest

    @property
    def is_trimmed(self):
        return bool(self.flags & FLAG_TRIMMED)

    def block_ids(self):
        return [bid for bid, _ in self.entries]

    def __repr__(self):
        return "Manifest(v%d, %d bytes, parent=%s, %d segments)" % (
            self.version,
            self.length,
            self.parent if self.parent else None,
            len(self.entries),
        )


def unpack(data):
    if len(data) < HEADER.size or data[:8] != MAGIC:
        raise ValueError("版本清单魔数不匹配")
    magic, version, length, parent, flags, digest = HEADER.unpack_from(data, 0)
    want = hashlib.sha256(data[: HEADER.size - HASH_LEN]
                          + b"\x00" * HASH_LEN
                          + data[HEADER.size:]).digest()
    if want != digest:
        raise ValueError("版本清单校验和不匹配（清单对象本身已损坏）")
    entries = []
    pos = HEADER.size
    while pos + ENTRY.size <= len(data):
        entries.append(ENTRY.unpack_from(data, pos))
        pos += ENTRY.size
    if pos != len(data):
        raise ValueError("版本清单尾部存在多余字节")
    total = sum(seg_len for _, seg_len in entries)
    if total != length:
        raise ValueError("版本清单各段长度之和与声明长度不一致")
    return Manifest(version, length, parent, entries, flags, digest)


def entry_byte_span(entries):
    """返回每个 entry 对应的逻辑字节区间 ``[(start, end), ...]``。"""
    spans = []
    off = 0
    for _, seg_len in entries:
        spans.append((off, off + seg_len))
        off += seg_len
    return spans


def entries_covering(entries, start, end):
    """返回与逻辑区间 [start, end) 相交的 entry：
    ``[(index, block_id, seg_len, seg_start, seg_end), ...]``。
    """
    out = []
    off = 0
    for i, (bid, seg_len) in enumerate(entries):
        seg_start, seg_end = off, off + seg_len
        if seg_end > start and seg_start < end:
            out.append((i, bid, seg_len, seg_start, seg_end))
        off = seg_end
    return out


def iter_full_blocks(entries):
    """遍历完整 4 KiB 块（长度等于 BLOCK_SIZE 的段），供快速路径使用。"""
    for bid, seg_len in entries:
        if seg_len == BLOCK_SIZE:
            yield bid
