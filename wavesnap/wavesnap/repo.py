"""WaveRepo：本地二进制波形快照库的核心实现。

版本模型
========
* 每个版本是一份不可变清单（manifest），描述逻辑波形由哪些 4 KiB 块拼成；
* ``import_version`` 发布初版；``derive`` 从任意现存版本派生一个事务；
* 事务内逐段接收 insert/delete/replace 修订，``commit`` 把整批修订原子发布
  为新版本，事务随后可继续以新版本为底稿接收下一批；
* ``delete_version`` 写墓碑，``gc`` 回收不再被任何现存版本或存活事务引用的
  块对象、清单对象以及崩溃遗留的无主事务目录。

崩溃安全
========
每批修订的提交流程（全程持有仓库锁、关键步骤 fsync）：

1. 修订先写入 ``txn/<tid>/<batch>/edit_NNNNNN``；
2. 原子写入 ``COMMIT`` 标记（含预分配版本号与清单哈希）；
3. 追加版本日志记录；
4. 原子写入 ``PUBLISHED`` 标记，并删除本批大块编辑载荷。

重开仓库时：有 COMMIT 但没有 PUBLISHED 的批次会被幂等补发布（按清单哈希
去重，日志已追加则只补标记）；没有 COMMIT 的批次永远不可见，随后可被 GC
回收。因此强制终止后，每批修订要么完整可见、要么完全不可见。GC 还会在锁内
重载索引/日志并压缩块索引，使长期运行的采集与回收进程不会用过时缓存回收
新数据。
"""

import json
import os
import struct
import time

from . import manifest as manifest_mod
from .blockstore import BLOCK_SIZE, BlockStore, atomic_write, fsync_dir
from .edits import apply_edits, manifest_to_pieces, rechunk
from .errors import (
    CorruptionError,
    InvalidEdit,
    LeaseExpired,
    NotFound,
    TransactionClosed,
    WavesnapError,
)

# 版本日志记录：type(u8) + vid(u32) + length(u64) + parent(u32) + hash(32B) = 49B
LOG_REC = struct.Struct(">BIQI32s")
LOG_REC_SIZE = LOG_REC.size
LOG_TYPE_VERSION = 1
LOG_TYPE_TOMBSTONE = 2

# 事务元数据：tid(u32) + base_vid(u32) = 8B
TXN_META_REC = struct.Struct(">II")
# 租约：过期时间戳(double) = 8B
LEASE_REC = struct.Struct(">d")
# COMMIT 标记：base_vid(u32) + new_vid(u32) + 清单哈希(32B) = 40B
COMMIT_REC = struct.Struct(">II32s")
# PUBLISHED 标记：new_vid(u32) = 4B
PUBLISHED_REC = struct.Struct(">I")

# 编辑记录：kind(u8) + pos(u32) + a(u32)，其后按类型跟数据
EDIT_HDR = struct.Struct(">BII")
EDIT_INSERT = 1
EDIT_DELETE = 2
EDIT_REPLACE = 3


class VersionInfo:
    """list_versions 返回的版本摘要。"""

    def __init__(self, vid, length, parent, manifest_name, is_trimmed,
                 deleted=False):
        self.vid = vid
        self.length = length
        self.parent = parent
        self.manifest_name = manifest_name
        self.is_trimmed = is_trimmed
        self.deleted = deleted

    def __repr__(self):
        tag = " [trimmed]" if self.is_trimmed else ""
        dead = " [deleted]" if self.deleted else ""
        return "v%d (%d bytes, parent=%s%s%s)" % (
            self.vid, self.length,
            self.parent if self.parent else "-", tag, dead,
        )


def repo_size(root):
    """统计仓库目录下所有普通文件的逻辑字节总数。"""
    total = 0
    for dirpath, _dirs, files in os.walk(root):
        for name in files:
            try:
                total += os.path.getsize(os.path.join(dirpath, name))
            except OSError:
                pass
    return total


def _merge_ranges(ranges):
    """合并相邻/相交的半开区间列表。"""
    if not ranges:
        return []
    ranges = sorted(ranges)
    out = [list(ranges[0])]
    for start, end in ranges[1:]:
        if start <= out[-1][1]:
            if end > out[-1][1]:
                out[-1][1] = end
        else:
            out.append([start, end])
    return [(s, e) for s, e in out]


class WaveRepo:
    """波形快照仓库。一个实例对应一个仓库目录，可被多个实例/进程并发打开，
    写操作通过文件锁串行化。"""

    def __init__(self, root, durable=True, lease_ttl=30.0):
        self.root = os.path.abspath(root)
        self.durable = durable
        self.lease_ttl = float(lease_ttl)
        os.makedirs(self.root, exist_ok=True)
        self.store = BlockStore(self.root, durable=durable)
        self.meta_path = os.path.join(self.root, "meta.json")
        # vid -> VersionInfo（含已删除版本，deleted 位区分）
        self._versions = {}
        self._txns = {}  # tid -> Txn（本进程打开的事务）
        self._load_meta()
        # 启动恢复：补发布带 COMMIT 标记的半成品批次。
        self._locked_recover()

    # ================================================================ 元数据
    def _load_meta(self):
        if os.path.exists(self.meta_path):
            with open(self.meta_path, "r", encoding="utf-8") as f:
                meta = json.load(f)
            self.next_vid = int(meta["next_vid"])
            self.next_tid = int(meta["next_tid"])
        else:
            self.next_vid = 1
            self.next_tid = 1
            self._save_meta()

    def _save_meta(self):
        atomic_write(
            self.meta_path,
            json.dumps(
                {"next_vid": self.next_vid, "next_tid": self.next_tid},
                indent=2,
            ).encode("utf-8"),
            durable=self.durable,
        )

    def _sync_watermarks_locked(self, persist=True):
        """以磁盘 meta、版本日志和事务目录为准，推进本实例的分配水位。

        长生命周期的回收进程可能在写入进程发布多个版本后才执行 GC；它内存
        中的 ``next_vid/next_tid`` 可能停留在打开仓库时的旧值。恢复流程若
        直接回写旧 meta，还会把新进程的版本号水位倒退回已使用编号。这里取
        磁盘已知最大值与本实例水位的最大值，保证编号单调且不碰撞。
        """
        if os.path.exists(self.meta_path):
            try:
                with open(self.meta_path, "r", encoding="utf-8") as f:
                    meta = json.load(f)
                self.next_vid = max(self.next_vid, int(meta.get("next_vid", 1)))
                self.next_tid = max(self.next_tid, int(meta.get("next_tid", 1)))
            except (OSError, ValueError, TypeError):
                # meta 损坏时版本日志/事务目录仍能提供水位；启动恢复会报告
                # 更严重的日志/清单问题，这里不让水位同步阻断 GC。
                pass

        if self._versions:
            self.next_vid = max(self.next_vid, max(self._versions) + 1)

        if os.path.isdir(self.store.txn_dir):
            for name in os.listdir(self.store.txn_dir):
                if name.isdigit():
                    self.next_tid = max(self.next_tid, int(name) + 1)

        if persist:
            self._save_meta()

    def _refresh_state_locked(self):
        """持锁重新加载其他长生命周期进程可能追加/压缩的持久状态。"""
        self.store.reload_index()
        self._replay_log()
        self._recover_txns()

    # ================================================================ 恢复
    def _locked_recover(self):
        self.store.lock()
        try:
            self._replay_log()
            self._recover_txns()
            self._sync_watermarks_locked()
        finally:
            self.store.unlock()

    def _replay_log(self):
        self._versions.clear()
        data = self.store.read_log()
        pos = 0
        while pos + LOG_REC.size <= len(data):
            rec_type, vid, length, parent, mhash = LOG_REC.unpack_from(data, pos)
            name = mhash.hex()
            if rec_type == LOG_TYPE_VERSION:
                self._versions[vid] = VersionInfo(
                    vid, length, parent, name, False, deleted=False
                )
            elif rec_type == LOG_TYPE_TOMBSTONE:
                if vid in self._versions:
                    self._versions[vid].deleted = True
            pos += LOG_REC.size

    def _txn_dir(self, tid):
        return os.path.join(self.store.txn_dir, "%012d" % tid)

    def _recover_txns(self):
        """扫描事务目录，幂等补发布所有已 COMMIT 未 PUBLISHED 的批次。"""
        if not os.path.isdir(self.store.txn_dir):
            return
        for name in sorted(os.listdir(self.store.txn_dir)):
            tdir = os.path.join(self.store.txn_dir, name)
            if not os.path.isdir(tdir):
                continue
            meta_path = os.path.join(tdir, "meta")
            if not os.path.exists(meta_path):
                continue
            tid = int(name)
            for batch in sorted(os.listdir(tdir)):
                bdir = os.path.join(tdir, batch)
                if not os.path.isdir(bdir):
                    continue
                commit_path = os.path.join(bdir, "COMMIT")
                published_path = os.path.join(bdir, "PUBLISHED")
                if not os.path.exists(commit_path):
                    continue  # 没有 COMMIT 的批次永远不可见，留给 GC
                with open(commit_path, "rb") as f:
                    base_vid, new_vid, mhash = COMMIT_REC.unpack(f.read())
                mname = mhash.hex()
                published = os.path.exists(published_path)
                if not published:
                    # 按清单哈希去重：崩溃可能发生在日志追加之后。
                    already = any(
                        v.manifest_name == mname
                        for v in self._versions.values()
                    )
                    if not already:
                        length = manifest_mod.unpack(
                            self.store.read_manifest_file(mname)
                        ).length
                        self.store.append_log(
                            LOG_REC.pack(
                                LOG_TYPE_VERSION, new_vid, length,
                                base_vid, mhash
                            )
                        )
                        self._versions[new_vid] = VersionInfo(
                            new_vid, length, base_vid, mname, False
                        )
                    atomic_write(
                        published_path,
                        PUBLISHED_REC.pack(new_vid),
                        durable=self.durable,
                    )
                    published = True

                if published:
                    # 发布事实已由版本日志 + 清单/块承载；编辑载荷只在提交
                    # 过程中用于重放，发布后可立即回收，避免整波 2 MiB 编辑
                    # 日志在崩溃事务目录中长期占用配额。
                    self._remove_edit_logs(bdir)
            self.next_tid = max(self.next_tid, tid + 1)
        self._sync_watermarks_locked()

    # ================================================================ 查询
    @property
    def bytes_read(self):
        """本实例自打开（或上次清零）以来实际读入的仓库正文字节数。"""
        return self.store.bytes_read

    def reset_read_counter(self):
        self.store.reset_read_counter()

    def list_versions(self, include_deleted=False):
        out = [
            v for v in sorted(self._versions.values(), key=lambda x: x.vid)
            if include_deleted or not v.deleted
        ]
        return out

    def exists(self, vid):
        info = self._versions.get(vid)
        return info is not None and not info.deleted

    def _require_version(self, vid):
        info = self._versions.get(vid)
        if info is None or info.deleted:
            raise NotFound("版本 %d 不存在或已删除" % vid)
        return info

    def get_manifest(self, vid):
        info = self._require_version(vid)
        return manifest_mod.unpack(
            self.store.read_manifest_file(info.manifest_name)
        )

    # ================================================================ 写入：初版
    def import_version(self, data):
        """导入一段完整波形作为初版，返回新版本号。"""
        if not isinstance(data, (bytes, bytearray)):
            raise InvalidEdit("初版数据必须是字节串")
        self.store.lock()
        try:
            self._refresh_state_locked()
            pieces = [("raw", bytes(data[i:i + BLOCK_SIZE]))
                      for i in range(0, len(data), BLOCK_SIZE)]
            entries, length = rechunk(pieces, self.store)
            return self._publish(0, entries, length, flags=0)
        finally:
            self.store.unlock()

    def _publish(self, parent_vid, entries, length, flags):
        """分配版本号、写清单、追加日志（调用方已持锁）。"""
        vid = self.next_vid
        self.next_vid += 1
        self._save_meta()
        blob = manifest_mod.pack(vid, length, parent_vid, entries, flags)
        mname = self.store.put_manifest(blob)
        self.store.append_log(
            LOG_REC.pack(
                LOG_TYPE_VERSION, vid, length, parent_vid,
                bytes.fromhex(mname)
            )
        )
        self._versions[vid] = VersionInfo(
            vid, length, parent_vid, mname, bool(flags)
        )
        return vid

    # ================================================================ 派生事务
    def derive(self, base_vid, heartbeat=False, lease_ttl=None):
        """从现存版本 base_vid 派生一个可逐段修订的事务。"""
        ttl = self.lease_ttl if lease_ttl is None else float(lease_ttl)
        self.store.lock()
        try:
            self._refresh_state_locked()
            base = self.get_manifest(base_vid)  # 校验底稿存在
            tid = self.next_tid
            self.next_tid += 1
            self._save_meta()
            tdir = self._txn_dir(tid)
            os.makedirs(tdir, exist_ok=True)
            atomic_write(
                os.path.join(tdir, "meta"),
                TXN_META_REC.pack(tid, base_vid),
                durable=self.durable,
            )
            txn = Txn(self, tid, tdir, base, ttl)
            txn.renew()
            self._txns[tid] = txn
            if heartbeat:
                txn.start_heartbeat()
            return txn
        finally:
            self.store.unlock()

    def open_txn(self, tid, heartbeat=False):
        """重新打开一个已存在的事务（另一个进程/命令使用）。"""
        tdir = self._txn_dir(tid)
        if not os.path.isdir(tdir):
            raise NotFound("事务 %d 不存在" % tid)
        self.store.lock()
        try:
            closed_marker = os.path.join(tdir, "CLOSED")
            if os.path.exists(closed_marker):
                os.remove(closed_marker)
            with open(os.path.join(tdir, "meta"), "rb") as f:
                meta_tid, base_vid = TXN_META_REC.unpack(f.read())
            # 刷新其他进程追加的日志/索引，并恢复该事务可能遗留的已提交批次，
            # 再以最新版本为底稿。
            self._refresh_state_locked()
            latest = self._latest_published_vid(tdir, base_vid)
            base = self.get_manifest(latest)
            txn = Txn(self, tid, tdir, base, self.lease_ttl)
            self._txns[tid] = txn
            txn.renew()
            if heartbeat:
                txn.start_heartbeat()
            return txn
        finally:
            self.store.unlock()

    def _latest_published_vid(self, tdir, fallback_vid):
        latest = fallback_vid
        if not os.path.isdir(tdir):
            return latest
        for batch in sorted(os.listdir(tdir)):
            p = os.path.join(tdir, batch, "PUBLISHED")
            if os.path.exists(p):
                with open(p, "rb") as f:
                    (latest,) = PUBLISHED_REC.unpack(f.read())
        return latest

    # ================================================================ 校验与恢复
    def _bad_ranges(self, man):
        """读取清单引用的全部块，返回不可读块对应的逻辑区间（已合并）。"""
        bad = []
        off = 0
        for bid, seg_len in man.entries:
            try:
                self.store.read_block(bid)
            except KeyError:
                bad.append((off, off + seg_len))
            off += seg_len
        return _merge_ranges(bad)

    def verify(self, vid):
        """校验版本，返回不可读字节区间列表（空列表表示完好）。"""
        man = self.get_manifest(vid)
        return self._bad_ranges(man)

    def restore(self, vid):
        """完整恢复版本；存在不可读区间时抛 CorruptionError。"""
        man = self.get_manifest(vid)
        bad = self._bad_ranges(man)
        if bad:
            raise CorruptionError(
                "版本 %d 存在不可读区间，无法完整恢复" % vid, bad
            )
        parts = []
        for bid, seg_len in man.entries:
            parts.append(self.store.read_block(bid)[:seg_len])
        return b"".join(parts)

    def read_range(self, vid, start, end):
        """恢复版本的 [start, end) 区间。

        区间内任何块不可读都会抛 CorruptionError（bad_ranges 给出该版本中
        全部不可读逻辑区间）；坏片段两侧的完好区间可单独调用本方法恢复。
        """
        man = self.get_manifest(vid)
        if start < 0 or end < start or end > man.length:
            raise InvalidEdit(
                "区间 [%d, %d) 非法（版本长度 %d）"
                % (start, end, man.length)
            )
        if start == end:
            return b""
        covered = manifest_mod.entries_covering(man.entries, start, end)
        bad = []
        chunks = []
        for _idx, bid, seg_len, seg_start, seg_end in covered:
            try:
                block = self.store.read_block(bid)
            except KeyError:
                bad.append((seg_start, seg_end))
                continue
            lo = max(start, seg_start) - seg_start
            hi = min(end, seg_end) - seg_start
            chunks.append((seg_start, block[lo:hi]))
        if bad:
            raise CorruptionError(
                "版本 %d 的请求区间包含不可读块" % vid,
                self._bad_ranges(man),
            )
        chunks.sort(key=lambda x: x[0])
        return b"".join(c for _off, c in chunks)

    # ================================================================ 剪除
    def trim(self, vid):
        """从受损版本剪除全部不可读区间，发布可完整恢复的新版本。"""
        self.store.lock()
        try:
            self._refresh_state_locked()
            man = self.get_manifest(vid)
            bad = self._bad_ranges(man)
            if not bad:
                raise WavesnapError("版本 %d 完好，无需剪除" % vid)
            good_entries = []
            off = 0
            for bid, seg_len in man.entries:
                seg = (off, off + seg_len)
                if not any(seg[1] > b0 and seg[0] < b1 for b0, b1 in bad):
                    good_entries.append((bid, seg_len))
                off += seg_len
            new_length = sum(seg_len for _, seg_len in good_entries)
            return self._publish(vid, good_entries, new_length,
                                 flags=manifest_mod.FLAG_TRIMMED)
        finally:
            self.store.unlock()

    # ================================================================ 删除与 GC
    def delete_version(self, vid):
        """为版本写墓碑。空间在下次 gc() 时回收。"""
        self.store.lock()
        try:
            self._refresh_state_locked()
            info = self._versions.get(vid)
            if info is None or info.deleted:
                raise NotFound("版本 %d 不存在或已删除" % vid)
            self.store.append_log(
                LOG_REC.pack(
                    LOG_TYPE_TOMBSTONE, vid, 0, 0, b"\x00" * 32
                )
            )
            self._versions[vid].deleted = True
        finally:
            self.store.unlock()

    def _lease_alive(self, tdir):
        p = os.path.join(tdir, "lease")
        if not os.path.exists(p):
            return False
        with open(p, "rb") as f:
            (expires,) = LEASE_REC.unpack(f.read())
        return time.time() < expires

    def gc(self):
        """回收无主块、清单和崩溃遗留的事务空间。

        存活根集合 = 所有未删除版本 + 租约未过期事务的底稿及已发布批次。
        返回统计字典。
        """
        self.store.lock()
        try:
            # 长生命周期回收进程必须先看到写入进程/崩溃恢复刚刚追加的版本日志
            # 和块索引，否则可能把新发布版本的根当成过期状态而回收。
            self._refresh_state_locked()

            alive_manifests = set()
            alive_blocks = set()
            reaped_txns = 0

            # 根 1：所有未删除版本
            for info in self._versions.values():
                if info.deleted:
                    continue
                self._add_manifest_roots(info.manifest_name,
                                         alive_manifests, alive_blocks)

            # 根 2：租约仍有效的事务（底稿 + 各已发布批次的清单）
            if os.path.isdir(self.store.txn_dir):
                for name in sorted(os.listdir(self.store.txn_dir)):
                    tdir = os.path.join(self.store.txn_dir, name)
                    if not os.path.isdir(tdir):
                        continue
                    closed = os.path.exists(os.path.join(tdir, "CLOSED"))
                    if not closed and self._lease_alive(tdir):
                        meta_p = os.path.join(tdir, "meta")
                        with open(meta_p, "rb") as f:
                            _tid, base_vid = TXN_META_REC.unpack(f.read())
                        base_info = self._versions.get(base_vid)
                        if base_info is not None:
                            self._add_manifest_roots(
                                base_info.manifest_name,
                                alive_manifests, alive_blocks
                            )
                        for batch in sorted(os.listdir(tdir)):
                            pub = os.path.join(tdir, batch, "PUBLISHED")
                            if os.path.exists(pub):
                                with open(pub, "rb") as f:
                                    (nvid,) = PUBLISHED_REC.unpack(f.read())
                                ninfo = self._versions.get(nvid)
                                if ninfo is not None:
                                    self._add_manifest_roots(
                                        ninfo.manifest_name,
                                        alive_manifests, alive_blocks
                                    )
                    else:
                        # 无主事务：整个目录都是可回收的遗留空间。
                        reaped_txns += 1
                        self._rmtree(tdir)

            # 回收孤儿清单（含崩溃残留的 .tmp 临时文件）
            manifests_removed = 0
            for mname in self.store.all_manifest_names():
                if mname not in alive_manifests:
                    self.store.remove_manifest(mname)
                    manifests_removed += 1
            self._sweep_tmp(self.store.manifests_dir)

            # 回收孤儿块：分两类
            #  (a) 索引中登记但不被任何存活根引用的块（磁盘上可能已损坏/
            #      被删除）——从索引登记角度统一计为回收；
            #  (b) 磁盘上存在但从未进入索引的崩溃遗留文件。
            alive_digests = {
                self.store.block_digest(bid).hex() for bid in alive_blocks
            }
            known = self.store.known_digests()
            bytes_freed = 0
            blocks_removed = 0
            orphan_files = 0
            for bid in self.store.all_block_ids():
                if bid in alive_blocks:
                    continue
                digest, _size = self.store._id_to_hash[bid]
                path = self.store.object_path(digest)
                try:
                    bytes_freed += os.path.getsize(path)
                except OSError:
                    pass
                self.store.remove_block(bid)
                blocks_removed += 1
            for path, name in self.store.all_block_files():
                if name in alive_digests or name in known:
                    continue
                try:
                    bytes_freed += os.path.getsize(path)
                    os.remove(path)
                    orphan_files += 1
                except OSError:
                    continue
            self._sweep_tmp(self.store.blocks_dir)
            self._sweep_root_tmp()

            # 压缩只追加的块索引：八份互不相同的 2 MiB 波形轮换后，若保留
            # 全部历史 id 记录，索引本身会超过题目给的 64 KiB 元数据余量。
            # 存活块的数字 id 保持不变；历史版本号/墓碑仍完整保留在
            # versions.log 中，不受块索引压缩影响。
            self.store.compact_index(alive_blocks)

            return {
                "blocks_removed": blocks_removed,
                "manifests_removed": manifests_removed,
                "orphan_files_removed": orphan_files,
                "txns_reaped": reaped_txns,
                "bytes_freed": bytes_freed,
            }
        finally:
            self.store.unlock()

    @staticmethod
    def _sweep_tmp(directory):
        """删除崩溃残留的 *.tmp 原子写临时文件。"""
        if not os.path.isdir(directory):
            return
        for dirpath, _dirs, files in os.walk(directory):
            for name in files:
                if name.endswith(".tmp"):
                    try:
                        os.remove(os.path.join(dirpath, name))
                    except FileNotFoundError:
                        pass

    def _sweep_root_tmp(self):
        """只清理仓库根目录下的原子写临时文件（meta/index 等）。

        不递归清理 ``txn/``：长事务的心跳可能正在原子替换 lease，递归删除
        其 ``*.tmp`` 会干扰续租。
        """
        try:
            names = os.listdir(self.root)
        except FileNotFoundError:
            return
        for name in names:
            if not name.endswith(".tmp"):
                continue
            path = os.path.join(self.root, name)
            try:
                if os.path.isfile(path):
                    os.remove(path)
            except FileNotFoundError:
                pass

    @staticmethod
    def _remove_edit_logs(bdir):
        """删除一个已发布批次的 edit_NNNNNN 载荷，保留 COMMIT/PUBLISHED。"""
        try:
            names = os.listdir(bdir)
        except FileNotFoundError:
            return
        for name in names:
            if name.startswith("edit_"):
                try:
                    os.remove(os.path.join(bdir, name))
                except FileNotFoundError:
                    pass

    def _add_manifest_roots(self, mname, alive_manifests, alive_blocks):
        if mname in alive_manifests:
            return
        alive_manifests.add(mname)
        man = manifest_mod.unpack(self.store.read_manifest_file(mname))
        for bid, _seg_len in man.entries:
            alive_blocks.add(bid)

    @staticmethod
    def _rmtree(path):
        import shutil

        shutil.rmtree(path, ignore_errors=True)

    def close(self):
        for txn in list(self._txns.values()):
            try:
                txn.close()
            except Exception:
                pass
        self._txns.clear()
        self.store.unlock()


class Txn:
    """派生事务：逐段接收修订，按批次原子发布。"""

    def __init__(self, repo, tid, tdir, base_manifest, lease_ttl):
        self.repo = repo
        self.tid = tid
        self.tdir = tdir
        self.base_manifest = base_manifest
        self.base_vid = base_manifest.version
        self.lease_ttl = lease_ttl
        self._pieces = manifest_to_pieces(base_manifest)
        self._pending = []  # 本批尚未提交的修订
        self._batch_seq = self._next_batch_seq()
        self.closed = False
        self._heartbeat = None

    def _next_batch_seq(self):
        seq = 0
        if os.path.isdir(self.tdir):
            for name in os.listdir(self.tdir):
                if os.path.isdir(os.path.join(self.tdir, name)):
                    try:
                        seq = max(seq, int(name) + 1)
                    except ValueError:
                        pass
        return seq

    # ------------------------------------------------------------ 租约
    def renew(self):
        """续租。测试可通过 force_expire() 模拟租约超时。"""
        self._check_open()
        atomic_write(
            os.path.join(self.tdir, "lease"),
            LEASE_REC.pack(time.time() + self.lease_ttl),
            durable=self.repo.durable,
        )

    def force_expire(self):
        """测试辅助：把租约写成已过期。"""
        atomic_write(
            os.path.join(self.tdir, "lease"),
            LEASE_REC.pack(0.0),
            durable=self.repo.durable,
        )

    def start_heartbeat(self):
        import threading

        if self._heartbeat is not None:
            return
        interval = max(0.05, self.lease_ttl / 3.0)
        stop = threading.Event()

        def loop():
            while not stop.wait(interval):
                try:
                    self.renew()
                except Exception:
                    return

        t = threading.Thread(target=loop, name="wavesnap-lease-%d" % self.tid,
                             daemon=True)
        t.start()
        self._heartbeat = (t, stop)

    def _check_open(self):
        if self.closed:
            raise TransactionClosed("事务 %d 已关闭" % self.tid)

    def _check_lease(self):
        p = os.path.join(self.tdir, "lease")
        if not os.path.exists(p):
            raise TransactionClosed("事务 %d 的租约文件丢失" % self.tid)
        with open(p, "rb") as f:
            (expires,) = LEASE_REC.unpack(f.read())
        if time.time() >= expires:
            raise LeaseExpired("事务 %d 租约已过期" % self.tid)

    # ------------------------------------------------------------ 修订
    def insert(self, pos, data):
        self._edit(("insert", pos, bytes(data)))

    def delete(self, pos, length):
        self._edit(("delete", pos, length))

    def replace(self, pos, length, data):
        self._edit(("replace", pos, length, bytes(data)))

    def _edit(self, edit):
        self._check_open()
        self._check_lease()
        # 立即在工作副本上演算，位置非法会马上报错。
        self._pieces = apply_edits(self._pieces, [edit])
        self._pending.append(edit)

    @property
    def pending_count(self):
        return len(self._pending)

    # ------------------------------------------------------------ 提交/中止
    def commit(self):
        """把本批修订原子发布为新版本，返版本号。事务继续以新版本为底稿。"""
        self._check_open()
        self._check_lease()
        repo = self.repo
        repo.store.lock()
        try:
            # 与长期打开的回收进程/其他写进程对账：拿到最新版本日志、事务
            # 恢复结果和块索引水位后再分配新版本号，避免编号回退或碰撞。
            repo._refresh_state_locked()

            batch_name = "%012d" % self._batch_seq
            bdir = os.path.join(self.tdir, batch_name)
            os.makedirs(bdir, exist_ok=True)

            # 1) 修订逐条落盘并 fsync
            for i, edit in enumerate(self._pending):
                self._write_edit(bdir, i, edit)

            # 崩溃注入点 A：编辑已落盘，但没有 COMMIT -> 整批必须完全不可见
            if os.environ.get("WAVESNAP_CRASH") == "pre_commit":
                os._exit(17)

            # 2) 重新分块、写块对象与清单
            entries, new_length = rechunk(self._pieces, repo.store)
            new_vid = repo.next_vid
            repo.next_vid += 1
            repo._save_meta()
            blob = manifest_mod.pack(
                new_vid, new_length, self.base_vid, entries, 0
            )
            mname = repo.store.put_manifest(blob)

            # 3) COMMIT 标记原子落盘——此后批次“可见性”已确定
            atomic_write(
                os.path.join(bdir, "COMMIT"),
                COMMIT_REC.pack(self.base_vid, new_vid,
                                bytes.fromhex(mname)),
                durable=repo.durable,
            )

            # 崩溃注入点 B：COMMIT 已落盘、版本日志尚未追加
            if os.environ.get("WAVESNAP_CRASH") in ("post_commit", "post_log"):
                if os.environ["WAVESNAP_CRASH"] == "post_commit":
                    os._exit(17)

            # 4) 追加版本日志（崩溃在这之后也不会重复：重开按清单哈希去重）
            repo.store.append_log(
                LOG_REC.pack(
                    LOG_TYPE_VERSION, new_vid, new_length, self.base_vid,
                    bytes.fromhex(mname)
                )
            )
            repo._versions[new_vid] = VersionInfo(
                new_vid, new_length, self.base_vid, mname, False
            )

            # 崩溃注入点 C：日志已追加、PUBLISHED 尚未写入 -> 重开幂等补发布
            if os.environ.get("WAVESNAP_CRASH") == "post_log":
                os._exit(17)

            # 5) PUBLISHED 标记
            atomic_write(
                os.path.join(bdir, "PUBLISHED"),
                PUBLISHED_REC.pack(new_vid),
                durable=repo.durable,
            )
            if repo.durable:
                fsync_dir(self.tdir)

            # 崩溃注入点 D：PUBLISHED 已落盘、commit 尚未返回版本号。
            # 此时发布已确定；重开/回收进程的恢复逻辑只依赖版本日志、清单和
            # COMMIT/PUBLISHED 小标记，编辑载荷可由 GC 清理。
            if os.environ.get("WAVESNAP_CRASH") == "post_published":
                os._exit(17)

            # 发布成功后立即删除本批大块编辑载荷；标记保留，供重开事务时
            # 找到最新已发布批次。
            WaveRepo._remove_edit_logs(bdir)
            if repo.durable:
                fsync_dir(bdir)

            # 事务推进到新底稿
            self.base_vid = new_vid
            self.base_manifest = manifest_mod.unpack(
                repo.store.read_manifest_file(mname)
            )
            self._pieces = manifest_to_pieces(self.base_manifest)
            self._pending = []
            self._batch_seq += 1
            return new_vid
        finally:
            repo.store.unlock()

    def _write_edit(self, bdir, index, edit):
        kind = edit[0]
        if kind == "insert":
            _, pos, data = edit
            hdr = EDIT_HDR.pack(EDIT_INSERT, pos, len(data))
            payload = data
        elif kind == "delete":
            _, pos, length = edit
            hdr = EDIT_HDR.pack(EDIT_DELETE, pos, length)
            payload = b""
        else:
            _, pos, length, data = edit
            hdr = EDIT_HDR.pack(EDIT_REPLACE, pos, length) + struct.pack(
                ">I", len(data)
            )
            payload = data
        path = os.path.join(bdir, "edit_%06d" % index)
        with open(path, "wb") as f:
            f.write(hdr)
            f.write(payload)
            f.flush()
            if self.repo.durable:
                os.fsync(f.fileno())
        if self.repo.durable:
            fsync_dir(bdir)

    def abort_batch(self):
        """丢弃本批尚未提交的修订，回到当前底稿。"""
        self._check_open()
        self._pieces = manifest_to_pieces(self.base_manifest)
        self._pending = []

    def abort(self):
        """中止整个事务并删除其事务目录。"""
        self._check_open()
        repo = self.repo
        repo.store.lock()
        try:
            WaveRepo._rmtree(self.tdir)
            if repo.durable:
                fsync_dir(repo.store.txn_dir)
            self.closed = True
            self._stop_heartbeat()
            repo._txns.pop(self.tid, None)
        finally:
            repo.store.unlock()

    def _stop_heartbeat(self):
        if self._heartbeat is not None:
            _t, stop = self._heartbeat
            stop.set()
            self._heartbeat = None

    def close(self):
        if self.closed:
            return
        self._stop_heartbeat()
        # 优雅关闭：写 CLOSED 标记。GC 见到该标记即可回收本事务目录，
        # 不必等待租约超时；重新 open_txn 时会删除标记并续租。
        try:
            atomic_write(
                os.path.join(self.tdir, "CLOSED"),
                b"closed",
                durable=self.repo.durable,
            )
        except OSError:
            pass
        self.closed = True
        self.repo._txns.pop(self.tid, None)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        if not self.closed:
            self.close()
        return False
