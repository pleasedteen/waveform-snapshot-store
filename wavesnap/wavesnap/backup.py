"""Continuous backup: one read-only full snapshot plus an append-only stream.

Layout (default ``<repo>.backup`` next to the repository, so it survives the
repository being reclaimed or deleted)::

    <backup>/
    +-- full/                  read-only full snapshot (never modified)
    |   +-- FULL.json          snapshot metadata
    |   +-- artifact/          blocks/ manifests/ index.log versions.log meta.json
    +-- stream.log             append-only incremental stream
    +-- lock                   cross-process append lock

Each successful publish (import / commit / trim) or delete appends exactly one
length+CRC framed record.  A torn or corrupt trailing record is ignored, so a
restore defaults to the previous complete point.

Restoring needs nothing but the full snapshot and this stream: the snapshot is
copied to a fresh repository and the records are replayed in order, recreating
the exact version numbers, parents and waveform bytes.
"""

import os
import shutil
import struct
import time
import zlib

from .blockstore import fsync_dir
from .errors import BackupError, CorruptionError, NotFound

FRAME_MAGIC = b"WSB1"
FRAME_HDR = struct.Struct(">4sII")  # magic + payload length + payload crc32

REC_COMMON = struct.Struct(">BQ")          # type + seq
REC_IMPORT_HDR = struct.Struct(">IIIQI")   # vid parent flags length nblocks
REC_IMPORT_SEG = struct.Struct(">I")       # segment length (data follows)
REC_EDITS_HDR = struct.Struct(">IIIQI")    # vid parent flags length nedits
REC_EDIT_HDR = struct.Struct(">BQQI")      # kind pos length data_len
REC_DELETE = struct.Struct(">I")           # vid
REC_MARK = struct.Struct(">BIIIQ")         # origin vid parent flags length
REC_TRIM_HDR = struct.Struct(">IIIQI")     # vid parent flags length nkept
REC_TRIM_KEEP = struct.Struct(">I")        # kept entry index

REC_IMPORT = 1
REC_EDITS = 2
REC_DELETE_TYPE = 3
REC_MARK_TYPE = 4
REC_TRIM = 5

EDIT_INSERT = 1
EDIT_DELETE = 2
EDIT_REPLACE = 3

_TYPE_TO_OP = {REC_IMPORT: "import", REC_EDITS: "edit",
               REC_DELETE_TYPE: "delete", REC_TRIM: "trim"}
_OP_TO_TYPE = {v: k for k, v in _TYPE_TO_OP.items()}


class BackupPoint:
    """One complete operation recorded in the backup stream."""

    def __init__(self, seq, op, vid, parent, length, flags=0, in_full=False):
        self.seq = seq
        self.op = op
        self.vid = vid
        self.parent = parent
        self.length = length
        self.flags = flags
        # True 表示该变更已包含在全备快照里（流中只留一条标记记录）。
        self.in_full = in_full

    def __repr__(self):
        return "BackupPoint(seq=%d %s v%d parent=%s %d bytes%s)" % (
            self.seq, self.op, self.vid, self.parent or "-", self.length,
            ", in-full" if self.in_full else "")


class RestoredPoint(BackupPoint):
    """A restored point; ``path`` holds the restored repository directory."""

    def __init__(self, seq, op, vid, parent, length, flags, path):
        BackupPoint.__init__(self, seq, op, vid, parent, length, flags)
        self.path = path

    def open(self):
        """把恢复出的目录重新打开为一个 WaveRepo。"""
        from .repo import WaveRepo

        return WaveRepo(self.path, enable_backup=False)


def _frame(payload):
    crc = zlib.crc32(payload) & 0xFFFFFFFF
    return FRAME_HDR.pack(FRAME_MAGIC, len(payload), crc) + payload


def _force_next_vid(repo, vid):
    """让下一次发布恰好分配 ``vid``，使重放严格还原历史版本号。"""
    if repo.next_vid != vid:
        repo.next_vid = vid
        repo._save_meta()


def _serialize(rec):
    """Serialize a record dict (seq may be 0) to a payload."""
    op = rec["op"]
    head = REC_COMMON.pack(REC_MARK_TYPE if op == "mark" else _OP_TO_TYPE[op],
                           rec["seq"])
    if op == "mark":
        origin = _OP_TO_TYPE[rec.get("origin", "edit")]
        return head + REC_MARK.pack(
            origin, rec["vid"], rec["parent"] or 0, rec["flags"],
            rec["length"])
    if op == "delete":
        return head + REC_DELETE.pack(rec["vid"])
    if op == "import":
        blocks = rec.get("blocks") or []
        body = REC_IMPORT_HDR.pack(
            rec["vid"], rec["parent"] or 0, rec["flags"],
            rec["length"], len(blocks))
        for seg in blocks:
            body += REC_IMPORT_SEG.pack(len(seg)) + seg
        return head + body
    if op == "edit":
        edits = rec.get("edits") or []
        body = REC_EDITS_HDR.pack(
            rec["vid"], rec["parent"] or 0, rec["flags"],
            rec["length"], len(edits))
        for kind, pos, length, data in edits:
            body += REC_EDIT_HDR.pack(kind, pos, length, len(data)) + data
        return head + body
    if op == "trim":
        kept = rec["kept"]
        body = REC_TRIM_HDR.pack(
            rec["vid"], rec["parent"] or 0, rec["flags"],
            rec["length"], len(kept))
        for idx in kept:
            body += REC_TRIM_KEEP.pack(idx)
        return head + body
    raise ValueError("unknown backup record op: %r" % (op,))


def _parse_payload(type_, seq, payload):
    """Parse one record payload; raises ValueError when malformed."""
    pos = 0

    def take(st, raw=None):
        nonlocal pos
        if raw is None:
            if pos + st.size > len(payload):
                raise ValueError("truncated backup record")
            out = st.unpack_from(payload, pos)
            pos += st.size
            return out
        if pos + raw > len(payload):
            raise ValueError("truncated backup record")
        out = payload[pos:pos + raw]
        pos += raw
        return out

    if type_ == REC_MARK_TYPE:
        origin, vid, parent, flags, length = take(REC_MARK)
        op = _TYPE_TO_OP.get(origin)
        if op is None:
            raise ValueError("unknown mark origin")
        return {"type": type_, "seq": seq, "op": "mark", "origin": op,
                "vid": vid, "parent": parent or None, "flags": flags,
                "length": length}
    if type_ == REC_DELETE_TYPE:
        (vid,) = take(REC_DELETE)
        return {"type": type_, "seq": seq, "op": "delete", "vid": vid,
                "parent": None, "flags": 0, "length": 0}
    if type_ == REC_IMPORT:
        vid, parent, flags, length, nblocks = take(REC_IMPORT_HDR)
        blocks = []
        for _ in range(nblocks):
            (seg_len,) = take(REC_IMPORT_SEG)
            blocks.append(take(None, seg_len))
        return {"type": type_, "seq": seq, "op": "import", "vid": vid,
                "parent": parent or None, "flags": flags, "length": length,
                "blocks": blocks}
    if type_ == REC_EDITS:
        vid, parent, flags, length, nedits = take(REC_EDITS_HDR)
        edits = []
        for _ in range(nedits):
            kind, epos, elen, dlen = take(REC_EDIT_HDR)
            data = take(None, dlen)
            edits.append((kind, epos, elen, data))
        return {"type": type_, "seq": seq, "op": "edit", "vid": vid,
                "parent": parent or None, "flags": flags, "length": length,
                "edits": edits}
    if type_ == REC_TRIM:
        vid, parent, flags, length, nkept = take(REC_TRIM_HDR)
        kept = []
        for _ in range(nkept):
            (idx,) = take(REC_TRIM_KEEP)
            kept.append(idx)
        return {"type": type_, "seq": seq, "op": "trim", "vid": vid,
                "parent": parent or None, "flags": flags, "length": length,
                "kept": kept}
    raise ValueError("unknown backup record type %d" % type_)


class BackupManager:
    """管理只读全备与追加式增量流。"""

    def __init__(self, repo, root):
        self.repo = repo
        self.root = os.path.abspath(root)
        self.full_dir = os.path.join(self.root, "full")
        self.artifact_dir = os.path.join(self.full_dir, "artifact")
        self.stream_path = os.path.join(self.root, "stream.log")
        self.lock_path = os.path.join(self.root, "lock")
        self._lock_fd = None

    # ------------------------------------------------------------ 锁
    def _lock(self):
        if self._lock_fd is not None:
            return
        os.makedirs(self.root, exist_ok=True)
        fd = os.open(self.lock_path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            import fcntl

            fcntl.flock(fd, fcntl.LOCK_EX)
        except OSError:
            os.close(fd)
            raise
        self._lock_fd = fd

    def _unlock(self):
        if self._lock_fd is None:
            return
        import fcntl

        fcntl.flock(self._lock_fd, fcntl.LOCK_UN)
        os.close(self._lock_fd)
        self._lock_fd = None

    # ------------------------------------------------------------ 全备
    def has_full(self):
        return os.path.isfile(os.path.join(self.full_dir, "FULL.json")) and \
            os.path.isdir(self.artifact_dir)

    def _create_full_locked(self, extra_log_records=None):
        """拷贝当前仓库状态为只读全备（调用方已持备份锁与仓库锁）。

        全备在“当前发布尚未追加版本日志”的时刻建立时，传入
        ``extra_log_records`` 把这些待发布版本的日志记录注入快照的
        versions.log，使快照包含该版本，从而只需在流中记一条紧凑标记。
        """
        if self.has_full():
            return
        os.makedirs(self.root, exist_ok=True)
        tmp = self.full_dir + ".tmp-%d" % os.getpid()
        if os.path.isdir(tmp):
            shutil.rmtree(tmp, ignore_errors=True)
        os.makedirs(tmp)
        art = os.path.join(tmp, "artifact")
        os.makedirs(art)
        src = self.repo.root
        for name in ("blocks", "manifests"):
            s = os.path.join(src, name)
            if os.path.isdir(s):
                shutil.copytree(s, os.path.join(art, name))
        for name in ("index.log", "versions.log", "meta.json"):
            s = os.path.join(src, name)
            if os.path.isfile(s):
                shutil.copyfile(s, os.path.join(art, name))
        if extra_log_records:
            with open(os.path.join(art, "versions.log"), "ab") as f:
                for rec in extra_log_records:
                    f.write(rec)
                f.flush()
                os.fsync(f.fileno())
        meta = {
            "format": 1,
            "created_at": time.time(),
            "base_seq": self._last_seq(),
            "next_vid": self.repo.next_vid,
        }
        with open(os.path.join(tmp, "FULL.json"), "wb") as f:
            import json

            f.write(json.dumps(meta, indent=2).encode("utf-8"))
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.full_dir)
        fsync_dir(self.root)
        self._make_read_only(self.full_dir)

    @staticmethod
    def _make_read_only(path):
        # 只把文件设为只读；目录保持可写，便于备份被显式清理/替换时删除。
        for dirpath, _dirs, files in os.walk(path):
            for name in files:
                try:
                    os.chmod(os.path.join(dirpath, name), 0o444)
                except OSError:
                    pass

    # ------------------------------------------------------------ 流读取
    def read_records(self):
        """读取全部完整记录；末尾不完整/校验失败的帧被忽略。

        返回 ``(records, valid_length)``，``valid_length`` 为最后一个完整帧
        结束处的字节偏移。
        """
        if not os.path.exists(self.stream_path):
            return [], 0
        with open(self.stream_path, "rb") as f:
            data = f.read()
        pos = 0
        recs = []
        last_seq = -1
        while pos + FRAME_HDR.size <= len(data):
            magic, plen, crc = FRAME_HDR.unpack_from(data, pos)
            if magic != FRAME_MAGIC:
                break
            start = pos + FRAME_HDR.size
            end = start + plen
            if end > len(data):
                break
            payload = data[start:end]
            if (zlib.crc32(payload) & 0xFFFFFFFF) != crc:
                break
            try:
                type_, seq = REC_COMMON.unpack_from(payload, 0)
                rec = _parse_payload(type_, seq,
                                     payload[REC_COMMON.size:])
            except (ValueError, struct.error):
                break
            if seq <= last_seq:
                break
            last_seq = seq
            recs.append(rec)
            pos = end
        return recs, pos

    def _last_seq(self):
        recs, _ = self.read_records()
        return recs[-1]["seq"] if recs else 0

    def _repair_stream_locked(self, valid_length):
        if not os.path.exists(self.stream_path):
            return
        if os.path.getsize(self.stream_path) > valid_length:
            with open(self.stream_path, "r+b") as f:
                f.truncate(valid_length)
                f.flush()
                os.fsync(f.fileno())

    # ------------------------------------------------------------ 追加
    def note_publish(self, rec):
        """记录一次成功的发布/删除；首次写入时先建立只读全备。

        ``rec`` 可带 ``_log_record``（已序列化的版本日志记录）：首次建立
        全备时把它注入快照的 versions.log，使快照直接包含本次版本，流中
        只留一条紧凑标记即可。
        """
        inject = rec.pop("_log_record", None)
        self._lock()
        try:
            os.makedirs(self.root, exist_ok=True)
            if not self.has_full():
                self._create_full_locked(
                    extra_log_records=[inject] if inject else None)
                # 刚建立的全备已包含本次发布的版本（或删除前的状态），
                # 用一条简短标记即可；删除需要真实记录以保留墓碑。
                if rec["op"] != "delete":
                    rec = {
                        "op": "mark",
                        "origin": rec["op"],
                        "vid": rec["vid"],
                        "parent": rec.get("parent"),
                        "flags": rec.get("flags", 0),
                        "length": rec.get("length", 0),
                    }
            return self._append_locked(rec)
        finally:
            self._unlock()

    def _append_locked(self, rec):
        recs, valid = self.read_records()
        self._repair_stream_locked(valid)
        for old in recs:
            if old["op"] == "delete":
                if rec["op"] == "delete" and old["vid"] == rec["vid"]:
                    return self._point(old)
                continue
            if rec["op"] != "delete" and old.get("vid") == rec["vid"] \
                    and old["op"] in ("mark", "import", "edit", "trim"):
                return self._point(old)
        seq = (recs[-1]["seq"] + 1) if recs else 1
        rec = dict(rec)
        rec["seq"] = seq
        payload = _serialize(rec)
        created = not os.path.exists(self.stream_path)
        with open(self.stream_path, "ab") as f:
            f.write(_frame(payload))
            f.flush()
            os.fsync(f.fileno())
        if created:
            fsync_dir(self.root)
        return self._point(rec)

    @staticmethod
    def _point(rec):
        op = rec.get("origin") if rec["op"] == "mark" else rec["op"]
        return BackupPoint(
            rec["seq"], op, rec["vid"], rec.get("parent"),
            rec.get("length", 0), rec.get("flags", 0),
            in_full=False,
        )

    # ------------------------------------------------------------ 查询与恢复
    def ensure_full(self):
        """确保只读全备已存在（必要时在当前状态下创建）。"""
        self._lock()
        try:
            os.makedirs(self.root, exist_ok=True)
            if not self.has_full():
                self._create_full_locked()
            return os.path.join(self.full_dir, "FULL.json")
        finally:
            self._unlock()

    def points(self):
        return [self._point(r) for r in self.read_records()[0]]

    def _resolve_target(self, upto):
        recs, _ = self.read_records()
        if not recs:
            return None, []
        if upto is None:
            target = recs[-1]["seq"]
        elif isinstance(upto, BackupPoint):
            target = upto.seq
        else:
            target = int(upto)
        chosen = [r for r in recs if r["seq"] <= target]
        if not chosen:
            raise NotFound("备份流中没有序号 <= %d 的完整时点" % target)
        return chosen[-1], chosen

    def restore(self, dest, upto=None):
        """把备份恢复到 ``dest``（必须不存在或为空），返回时点摘要。"""
        if not self.has_full():
            raise BackupError("尚未建立只读全备，无法恢复")
        last, chosen = self._resolve_target(upto)
        dest = os.path.abspath(dest)
        if os.path.exists(dest) and os.listdir(dest):
            raise BackupError("恢复目标 %s 已存在且非空" % dest)
        os.makedirs(dest, exist_ok=True)
        self._copy_artifact(self.artifact_dir, dest)

        from .repo import WaveRepo

        repo = WaveRepo(dest, enable_backup=False)
        try:
            for rec in chosen:
                self._apply(repo, rec)
            if last is None:
                infos = repo.list_versions()
                vid = infos[-1].vid if infos else 0
                point = RestoredPoint(0, "full", vid, None, 0, 0, dest)
            else:
                p = self._point(last)
                point = RestoredPoint(
                    p.seq, p.op, p.vid, p.parent, p.length, p.flags, dest)
        finally:
            repo.close()
        return point

    @staticmethod
    def _copy_artifact(src, dest):
        for name in os.listdir(src):
            s = os.path.join(src, name)
            d = os.path.join(dest, name)
            if os.path.isdir(s):
                shutil.copytree(s, d)
            else:
                shutil.copyfile(s, d)
                os.chmod(d, 0o644)
        # copytree 会继承只读权限，需要放开以便重放写入。
        for dirpath, dirs, files in os.walk(dest):
            for name in dirs:
                try:
                    os.chmod(os.path.join(dirpath, name), 0o755)
                except OSError:
                    pass
            for name in files:
                try:
                    os.chmod(os.path.join(dirpath, name), 0o644)
                except OSError:
                    pass

    def _apply(self, repo, rec):
        op = rec["op"]
        if op == "mark":
            info = repo._versions.get(rec["vid"])
            if info is None:
                raise CorruptionError(
                    "全备中缺少标记版本 v%d" % rec["vid"], [])
            if info.parent != (rec.get("parent") or 0):
                raise CorruptionError(
                    "全备中 v%d 的父版本与备份流不一致" % rec["vid"], [])
            return
        if op == "import":
            data = b"".join(rec.get("blocks") or [])
            _force_next_vid(repo, rec["vid"])
            vid = repo.import_version(data)
            if vid != rec["vid"]:
                raise CorruptionError(
                    "重放导入得到 v%d，备份流期望 v%d" % (vid, rec["vid"]), [])
            return
        if op == "edit":
            _force_next_vid(repo, rec["vid"])
            txn = repo.derive(rec["parent"], allow_deleted=True)
            try:
                for kind, pos, length, data in rec.get("edits") or []:
                    if kind == EDIT_INSERT:
                        txn.insert(pos, data)
                    elif kind == EDIT_DELETE:
                        txn.delete(pos, length)
                    elif kind == EDIT_REPLACE:
                        txn.replace(pos, length, data)
                    else:
                        raise CorruptionError(
                            "未知备份修订类型 %d" % kind, [])
                vid = txn.commit()
            finally:
                txn.close()
            if vid != rec["vid"]:
                raise CorruptionError(
                    "重放派生得到 v%d，备份流期望 v%d" % (vid, rec["vid"]), [])
            return
        if op == "trim":
            parent = repo.get_manifest(rec["parent"], allow_deleted=True)
            kept = [parent.entries[i] for i in rec["kept"]]
            length = sum(seg for _, seg in kept)
            _force_next_vid(repo, rec["vid"])
            vid = repo._publish_entries(
                rec["parent"], kept, length, rec.get("flags", 0))
            if vid != rec["vid"]:
                raise CorruptionError(
                    "重放剪除得到 v%d，备份流期望 v%d" % (vid, rec["vid"]), [])
            return
        if op == "delete":
            if rec["vid"] in repo._versions:
                repo.delete_version(rec["vid"])
            return
        raise CorruptionError("未知备份记录 %r" % (op,), [])
