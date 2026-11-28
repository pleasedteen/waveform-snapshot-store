"""字节级修订的应用与重新分块。

一份波形在内存中用 *piece（片段）* 列表表示，piece 有两种：

* ``("ref", block_id, src_off, length)``：引用已存储块 ``block_id`` 中
  从 ``src_off`` 开始的 ``length`` 字节；
* ``("raw", data)``：尚未入块的新数据字节串。

一批修订（edit）按顺序作用在不断变化的逻辑流上，支持三种操作：

* ``("insert", pos, data)``：在字节位置 ``pos`` 前插入 ``data``；
* ``("delete", pos, length)``：删除 ``[pos, pos+length)``；
* ``("replace", pos, length, data)``：等价于先删除再插入（长度可不等）。

所有修订先在 piece 列表上完成，最后再整体重新切成 4 KiB 块并写入存储，
保证整批修订原子发布。
"""

from .blockstore import BLOCK_SIZE
from .errors import InvalidEdit


def manifest_to_pieces(manifest):
    """把版本清单展开成 ref piece 列表。"""
    return [("ref", bid, 0, seg_len) for bid, seg_len in manifest.entries]


def _piece_len(piece):
    return piece[3] if piece[0] == "ref" else len(piece[1])


def _split_piece(piece, cut):
    """在 piece 内部相对偏移 cut 处切成两个 piece（cut 可为 0 或全长）。"""
    kind = piece[0]
    if kind == "ref":
        _, bid, src_off, length = piece
        return (
            ("ref", bid, src_off, cut),
            ("ref", bid, src_off + cut, length - cut),
        )
    data = piece[1]
    return ("raw", data[:cut]), ("raw", data[cut:])


def _locate(pieces, pos):
    """返回包含逻辑位置 pos 的 (piece_index, piece 内偏移)。

    pos 等于总长度时定位到末尾之后。
    """
    if pos < 0:
        raise InvalidEdit("位置不能为负数: %d" % pos)
    off = 0
    for i, piece in enumerate(pieces):
        plen = _piece_len(piece)
        if pos < off + plen:
            return i, pos - off
        off += plen
    if pos == off:
        return len(pieces), 0
    raise InvalidEdit("位置 %d 超出波形长度 %d" % (pos, off))


def _check_pos(pieces, pos):
    total = sum(_piece_len(p) for p in pieces)
    if pos < 0 or pos > total:
        raise InvalidEdit("位置 %d 超出当前波形长度 %d" % (pos, total))
    return total


def apply_edits(pieces, edits):
    """在 piece 列表上顺序应用一批修订，返回新的 piece 列表。"""
    pieces = list(pieces)
    for edit in edits:
        kind = edit[0]
        if kind == "insert":
            _, pos, data = edit
            if not isinstance(data, (bytes, bytearray)) or len(data) == 0:
                raise InvalidEdit("插入数据必须是非空字节串")
            _check_pos(pieces, pos)
            idx, inner = _locate(pieces, pos)
            if inner > 0:
                left, right = _split_piece(pieces[idx], inner)
                pieces[idx:idx + 1] = [left, ("raw", bytes(data)), right]
            else:
                pieces.insert(idx, ("raw", bytes(data)))
        elif kind == "delete":
            _, pos, length = edit
            total = _check_pos(pieces, pos)
            if length < 0 or pos + length > total:
                raise InvalidEdit(
                    "删除区间 [%d, %d) 超出当前波形长度 %d"
                    % (pos, pos + length, total)
                )
            if length == 0:
                continue
            pieces = _erase(pieces, pos, pos + length)
        elif kind == "replace":
            _, pos, length, data = edit
            if not isinstance(data, (bytes, bytearray)) or len(data) == 0:
                raise InvalidEdit("替换数据必须是非空字节串")
            total = _check_pos(pieces, pos)
            if length < 0 or pos + length > total:
                raise InvalidEdit(
                    "替换区间 [%d, %d) 超出当前波形长度 %d"
                    % (pos, pos + length, total)
                )
            if length > 0:
                pieces = _erase(pieces, pos, pos + length)
            idx, inner = _locate(pieces, pos)
            if inner > 0:
                left, right = _split_piece(pieces[idx], inner)
                pieces[idx:idx + 1] = [left, ("raw", bytes(data)), right]
            else:
                pieces.insert(idx, ("raw", bytes(data)))
        else:
            raise InvalidEdit("未知修订类型: %r" % (kind,))
    return pieces


def _erase(pieces, start, end):
    """删除逻辑区间 [start, end)，返回新的 piece 列表。"""
    out = []
    off = 0
    for piece in pieces:
        plen = _piece_len(piece)
        p_start, p_end = off, off + plen
        if p_end <= start or p_start >= end:
            out.append(piece)  # 完全在删除区间之外
        else:
            local_lo = max(0, start - p_start)
            local_hi = min(plen, end - p_start)
            if local_lo > 0:
                out.append(_split_piece(piece, local_lo)[0])
            if local_hi < plen:
                out.append(_split_piece(piece, local_hi)[1])
        off = p_end
    return out


def rechunk(pieces, store):
    """把 piece 列表重新切成 4 KiB 块并写入 store。

    返回 ``(entries, new_length)``，entries 为 ``[(block_id, seg_len), ...]``。

    快速路径：若某个 piece 本身就是长度 4 KiB 的整盘 ref（块对齐修订的常见
    情形），直接复用其块 id，不需要把字节读出来再哈希一次。
    """
    entries = []
    buffer = bytearray()  # 跨 piece 累积未满一块的原始字节

    def flush_buffer():
        if not buffer:
            return
        # 缓冲区长度不会超过 BLOCK_SIZE-1，加上下一个 piece 才可能满块。
        bid = store.put_block(bytes(buffer))
        entries.append((bid, len(buffer)))
        buffer.clear()

    for piece in pieces:
        if piece[0] == "ref":
            _, bid, src_off, length = piece
            if not buffer and src_off == 0 and length == BLOCK_SIZE:
                # 块边界上的整盘引用直接复用，无需把字节读回再哈希。
                entries.append((bid, BLOCK_SIZE))
                continue
            # 带偏移的子区间引用（或缓冲区已有残留）：读出字节走统一拼块流程。
            data = store.read_block(bid)[src_off:src_off + length]
        else:
            data = piece[1]

        if buffer:
            need = BLOCK_SIZE - len(buffer)
            buffer += data[:need]
            data = data[need:]
            if len(buffer) == BLOCK_SIZE:
                bid = store.put_block(bytes(buffer))
                entries.append((bid, BLOCK_SIZE))
                buffer.clear()
        # data 现在从块边界开始，整盘部分直接切块。
        full = len(data) // BLOCK_SIZE
        for i in range(full):
            chunk = data[i * BLOCK_SIZE:(i + 1) * BLOCK_SIZE]
            entries.append((store.put_block(chunk), BLOCK_SIZE))
        buffer += data[full * BLOCK_SIZE:]

    if buffer:
        entries.append((store.put_block(bytes(buffer)), len(buffer)))

    new_length = sum(seg_len for _, seg_len in entries)
    return entries, new_length
