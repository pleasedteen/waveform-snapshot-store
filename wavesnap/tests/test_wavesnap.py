"""wavesnap 功能与资源开销测试。

一条命令运行全部测试：

    ./run_tests.sh
    # 或：python3 -m unittest -v tests.test_wavesnap

测试全程使用 tests/fixtures.py 的固定种子本地夹具与嵌入式存储。
"""

import hashlib
import json
import os
import shutil
import struct
import subprocess
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from wavesnap import (  # noqa: E402
    CorruptionError,
    InvalidEdit,
    NotFound,
    WaveRepo,
    repo_size,
)
from wavesnap.blockstore import BLOCK_SIZE  # noqa: E402

from . import fixtures  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
HELPER = os.path.join(HERE, "_helper.py")
SRC = os.path.dirname(HERE)


def run_helper(mode, repo_path, *args, env_extra=None, kill=False):
    """以独立本地进程运行 tests/_helper.py。"""
    env = dict(os.environ)
    env["PYTHONPATH"] = SRC
    env["WAVESNAP_SRC"] = SRC
    if env_extra:
        env.update(env_extra)
    cmd = [sys.executable, "-P", HELPER, mode, repo_path, *map(str, args)]
    if kill:
        proc = subprocess.Popen(
            cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE
        )
        # 等它打印 TXN 行，确保修订已在内存中完成
        line = proc.stdout.readline().decode().strip()
        proc.kill()
        proc.wait()
        return line, proc
    proc = subprocess.run(cmd, env=env, capture_output=True, text=True)
    if proc.returncode != 0:
        raise AssertionError(
            "helper 失败(rc=%d): %s\n%s" % (proc.returncode, cmd, proc.stderr)
        )
    return proc.stdout.strip()


class TempRepoMixin:
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wavesnap-test-")
        self.repo_path = os.path.join(self.tmp, "repo")
        self.repo = WaveRepo(self.repo_path)

    def tearDown(self):
        self.repo.close()
        shutil.rmtree(self.tmp, ignore_errors=True)


class TestBasics(TempRepoMixin, unittest.TestCase):
    def test_import_list_restore(self):
        data = bytes(range(256)) * 64  # 16 KiB
        vid = self.repo.import_version(data)
        self.assertEqual(vid, 1)
        versions = self.repo.list_versions()
        self.assertEqual([v.vid for v in versions], [1])
        self.assertEqual(versions[0].length, len(data))
        self.assertEqual(self.repo.restore(1), data)

    def test_insert_delete_replace_and_batch_atomicity(self):
        data = b"".join(bytes([i % 256]) * BLOCK_SIZE for i in range(8))
        v1 = self.repo.import_version(data)

        txn = self.repo.derive(v1)
        txn.insert(BLOCK_SIZE, b"INS" * 100)
        txn.delete(0, 10)
        txn.replace(BLOCK_SIZE * 2, 16, b"R" * 16)
        # 同一批次里多个修订按顺序作用在不断变化的逻辑流上
        v2 = txn.commit()

        expected = bytearray(data)
        # 与事务中的修订序列完全一致，顺序作用于不断变化的逻辑流：
        expected[BLOCK_SIZE:BLOCK_SIZE] = b"INS" * 100
        del expected[0:10]
        expected[BLOCK_SIZE * 2:BLOCK_SIZE * 2 + 16] = b"R" * 16
        self.assertEqual(self.repo.restore(v2), bytes(expected))

        # 事务继续以 v2 为底稿接收下一批
        txn.replace(0, 4, b"HEAD")
        v3 = txn.commit()
        head = self.repo.read_range(v3, 0, 4)
        self.assertEqual(head, b"HEAD")
        txn.close()

    def test_unaligned_edits_and_abort_batch(self):
        data = b"".join(bytes([i % 256]) * BLOCK_SIZE for i in range(4))
        v1 = self.repo.import_version(data)
        txn = self.repo.derive(v1)
        txn.insert(123, b"abc")
        txn.replace(5000, 7, b"1234567")
        txn.delete(9000, 33)
        staged = txn.pending_count
        self.assertEqual(staged, 3)
        txn.abort_batch()
        v2 = txn.commit()  # 空批次也能发布，内容应与底稿一致
        self.assertEqual(self.repo.restore(v2), data)
        txn.close()

    def test_invalid_edit_rejected(self):
        v1 = self.repo.import_version(b"x" * BLOCK_SIZE)
        txn = self.repo.derive(v1)
        with self.assertRaises(InvalidEdit):
            txn.insert(BLOCK_SIZE + 1, b"a")
        with self.assertRaises(InvalidEdit):
            txn.delete(0, BLOCK_SIZE + 1)
        txn.close()

    def test_delete_and_gc_reclaims_space(self):
        data = b"".join(bytes([i % 256]) * BLOCK_SIZE for i in range(8))
        v1 = self.repo.import_version(data)
        txn = self.repo.derive(v1)
        txn.replace(0, BLOCK_SIZE, b"Q" * BLOCK_SIZE)
        v2 = txn.commit()
        txn.close()

        # v1 独有块应在删除 v1 + gc 后被回收
        before = repo_size(self.repo_path)
        self.repo.delete_version(v1)
        with self.assertRaises(NotFound):
            self.repo.verify(v1)
        stats = self.repo.gc()
        self.assertGreater(stats["blocks_removed"], 0)
        after = repo_size(self.repo_path)
        self.assertLess(after, before)
        # v2 仍然完好
        self.assertEqual(self.repo.verify(v2), [])
        self.assertEqual(
            self.repo.restore(v2),
            b"Q" * BLOCK_SIZE + data[BLOCK_SIZE:],
        )

    def test_dedup_keeps_common_blocks(self):
        data = os.urandom(BLOCK_SIZE * 4)
        v1 = self.repo.import_version(data)
        txn = self.repo.derive(v1)
        # 等长替换第一个块，其余三块与 v1 共享（内容寻址去重）
        txn.replace(0, BLOCK_SIZE, b"N" * BLOCK_SIZE)
        v2 = txn.commit()
        txn.close()
        self.repo.delete_version(v1)
        stats = self.repo.gc()
        # 只回收被替换掉的那一个旧块，共享块保留
        self.assertEqual(stats["blocks_removed"], 1)
        self.assertEqual(
            self.repo.restore(v2), b"N" * BLOCK_SIZE + data[BLOCK_SIZE:]
        )

    def test_gc_sweeps_crash_orphan_and_tmp_files(self):
        data = b"".join(bytes([i % 256]) * BLOCK_SIZE for i in range(4))
        v1 = self.repo.import_version(data)
        blocks_dir = os.path.join(self.repo_path, "blocks")
        man_dir = os.path.join(self.repo_path, "manifests")
        # 模拟崩溃遗留：未入索引的孤儿块文件 + 各处 .tmp 临时文件
        orphan = os.path.join(blocks_dir, "ab",
                              "ab" * 32)
        os.makedirs(os.path.dirname(orphan), exist_ok=True)
        with open(orphan, "wb") as f:
            f.write(b"orphan" * 1000)
        with open(os.path.join(blocks_dir, "x.tmp"), "wb") as f:
            f.write(b"tmp" * 100)
        with open(os.path.join(man_dir, "y.tmp"), "wb") as f:
            f.write(b"tmp" * 100)
        before = repo_size(self.repo_path)
        stats = self.repo.gc()
        after = repo_size(self.repo_path)
        self.assertGreaterEqual(stats["orphan_files_removed"], 1)
        self.assertFalse(os.path.exists(orphan))
        self.assertFalse(os.path.exists(os.path.join(blocks_dir, "x.tmp")))
        self.assertFalse(os.path.exists(os.path.join(man_dir, "y.tmp")))
        self.assertLess(after, before)
        # 现存版本完好无损
        self.assertEqual(self.repo.restore(v1), data)

    def test_empty_import_and_subsequent_edits(self):
        v0 = self.repo.import_version(b"")
        self.assertEqual(self.repo.restore(v0), b"")
        txn = self.repo.derive(v0)
        txn.insert(0, b"abc")
        v1 = txn.commit()
        self.assertEqual(self.repo.restore(v1), b"abc")
        txn.delete(0, 3)
        v2 = txn.commit()
        self.assertEqual(self.repo.restore(v2), b"")
        txn.close()

    def test_range_spanning_block_boundaries(self):
        data = bytes((i * 7) % 256 for i in range(BLOCK_SIZE * 3 + 123))
        v1 = self.repo.import_version(data)
        # 跨三块、首尾均非对齐的区间
        got = self.repo.read_range(v1, 100, BLOCK_SIZE * 2 + 50)
        self.assertEqual(got, data[100:BLOCK_SIZE * 2 + 50])
        # 空区间与单字节
        self.assertEqual(self.repo.read_range(v1, 10, 10), b"")
        self.assertEqual(self.repo.read_range(v1, 0, 1), data[:1])
        with self.assertRaises(InvalidEdit):
            self.repo.read_range(v1, 0, len(data) + 1)

    def test_lock_conflicts_with_second_process(self):
        # flock 是进程级互斥：用一个持有锁不退出的子进程验证第二个写入者被拒。
        holder = r'''
import os, sys, time
sys.path.insert(0, os.environ["WAVESNAP_SRC"])
from wavesnap import WaveRepo
repo = WaveRepo(sys.argv[1])
repo.store.lock()
print("LOCKED", flush=True)
time.sleep(20)
'''
        env = dict(os.environ, PYTHONPATH=SRC, WAVESNAP_SRC=SRC)
        proc = subprocess.Popen(
            [sys.executable, "-c", holder, self.repo_path],
            env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        self.assertEqual(proc.stdout.readline().decode().strip(), "LOCKED")
        try:
            from wavesnap.errors import Blocked
            with self.assertRaises(Blocked):
                self.repo.import_version(b"x")
        finally:
            proc.kill()
            proc.wait()

    def test_gc_after_trim_keeps_new_version_recoverable(self):
        data = b"".join(bytes([i % 256]) * BLOCK_SIZE for i in range(5))
        v1 = self.repo.import_version(data)
        man = self.repo.get_manifest(v1)
        bad_bid = man.entries[2][0]
        os.remove(self.repo.store.object_path(
            self.repo.store.block_digest(bad_bid)))
        v2 = self.repo.trim(v1)
        # 删除受损旧版本并回收：剪除版引用的块必须全部保留
        self.repo.delete_version(v1)
        stats = self.repo.gc()
        self.assertGreaterEqual(stats["blocks_removed"], 1)
        self.assertEqual(self.repo.verify(v2), [])
        self.assertEqual(self.repo.restore(v2),
                         data[:2 * BLOCK_SIZE] + data[3 * BLOCK_SIZE:])


class TestCorruption(TempRepoMixin, unittest.TestCase):
    def _make_version(self):
        data = b"".join(bytes([i % 256]) * BLOCK_SIZE for i in range(6))
        return self.repo.import_version(data), data

    def _corrupt_one_block(self, vid, block_index):
        """删除版本第 block_index 个块的对象文件，模拟不可读字节。"""
        man = self.repo.get_manifest(vid)
        bid = man.entries[block_index][0]
        digest = self.repo.store.block_digest(bid)
        path = self.repo.store.object_path(digest)
        os.remove(path)
        return block_index * BLOCK_SIZE, (block_index + 1) * BLOCK_SIZE

    def test_verify_reports_bad_ranges(self):
        vid, _ = self._make_version()
        b0, b1 = self._corrupt_one_block(vid, 2)
        self.assertEqual(self.repo.verify(vid), [(b0, b1)])

    def test_full_restore_blocked_but_neighbors_recoverable(self):
        vid, data = self._make_version()
        b0, b1 = self._corrupt_one_block(vid, 2)
        with self.assertRaises(CorruptionError) as ctx:
            self.repo.restore(vid)
        self.assertEqual(ctx.exception.bad_ranges, [(b0, b1)])

        # 坏片段两侧的完好区间仍可单独恢复
        left = self.repo.read_range(vid, 0, b0)
        self.assertEqual(left, data[:b0])
        right = self.repo.read_range(vid, b1, len(data))
        self.assertEqual(right, data[b1:])
        # 命中坏块的区间请求被拒绝，并继续报告全部损坏区间
        with self.assertRaises(CorruptionError) as ctx:
            self.repo.read_range(vid, b0 - 1, b1 + 1)
        self.assertEqual(ctx.exception.bad_ranges, [(b0, b1)])

    def test_trim_publishes_clean_version_but_bad_still_reported(self):
        vid, data = self._make_version()
        b0, b1 = self._corrupt_one_block(vid, 2)
        new_vid = self.repo.trim(vid)

        # 新版本可完整恢复，内容等于原波形剔除坏区间
        self.assertEqual(self.repo.verify(new_vid), [])
        self.assertEqual(
            self.repo.restore(new_vid), data[:b0] + data[b1:]
        )
        # 原受损版本仍引用坏内容，继续报告损坏
        self.assertEqual(self.repo.verify(vid), [(b0, b1)])
        self.assertTrue(self.repo.list_versions())
        trimmed = next(v for v in self.repo.list_versions()
                       if v.vid == new_vid)
        self.assertTrue(trimmed.is_trimmed)

    def test_trim_clean_version_is_noop_error(self):
        vid, _ = self._make_version()
        with self.assertRaises(Exception):
            self.repo.trim(vid)

    def test_descendant_keeps_reporting_bad_content(self):
        # 从受损版本派生的版本若仍引用坏块，校验同样报告损坏
        vid, data = self._make_version()
        b0, b1 = self._corrupt_one_block(vid, 2)
        txn = self.repo.derive(vid)
        txn.replace(0, 4, b"NEW!")  # 只动第一个块，坏块仍被引用
        child = txn.commit()
        txn.close()
        bad = self.repo.verify(child)
        self.assertIn((b0, b1), bad)
        # 剪除后新版本干净
        clean = self.repo.trim(child)
        self.assertEqual(self.repo.verify(clean), [])


class TestCrashAndConcurrency(TempRepoMixin, unittest.TestCase):
    def test_uncommitted_batch_fully_invisible_and_gc_reaps(self):
        v1 = self.repo.import_version(b"A" * BLOCK_SIZE * 2)
        line, proc = run_helper(
            "crash_uncommitted", self.repo_path, v1, kill=True
        )
        self.assertTrue(line.startswith("TXN "))
        self.assertNotEqual(proc.returncode, 0)

        # 重开：版本列表只有 v1，半成品批次完全不可见
        fresh = WaveRepo(self.repo_path)
        self.assertEqual([v.vid for v in fresh.list_versions()], [v1])

        # 租约已过期（helper 用超长 TTL，这里强制过期模拟超时）
        tdir = os.path.join(self.repo_path, "txn",
                            os.listdir(os.path.join(self.repo_path, "txn"))[0])
        from wavesnap.repo import LEASE_REC
        lease = os.path.join(tdir, "lease")
        with open(lease, "wb") as f:
            f.write(LEASE_REC.pack(0.0))
            f.flush()
            os.fsync(f.fileno())
        stats = fresh.gc()
        self.assertEqual(stats["txns_reaped"], 1)
        self.assertFalse(os.path.exists(tdir))
        fresh.close()

    def _crash_at_injection_point(self, point, repo_path):
        """在独立进程的提交过程中于指定注入点强制终止。"""
        setup = WaveRepo(repo_path)
        v1 = setup.import_version(b"B" * BLOCK_SIZE * 2)
        setup.close()
        proc = subprocess.Popen(
            [sys.executable, "-P", HELPER, "crash_post_commit",
             repo_path, str(v1), point],
            env=dict(os.environ, PYTHONPATH=SRC, WAVESNAP_SRC=SRC),
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        _stdout, stderr = proc.communicate(timeout=30)
        self.assertEqual(proc.returncode, 17, stderr.decode())

    def test_crash_pre_commit_batch_fully_invisible(self):
        sub = os.path.join(self.tmp, "crash-pre")
        self._crash_at_injection_point("pre_commit", sub)
        # 注入点 A：编辑已落盘但无 COMMIT —— 整批完全不可见
        fresh = WaveRepo(sub)
        self.assertEqual([v.vid for v in fresh.list_versions()], [1])
        self.assertEqual(fresh.restore(1), b"B" * BLOCK_SIZE * 2)
        # 无主事务空间可被回收
        tdir = os.path.join(sub, "txn", os.listdir(os.path.join(sub, "txn"))[0])
        from wavesnap.repo import LEASE_REC
        with open(os.path.join(tdir, "lease"), "wb") as f:
            f.write(LEASE_REC.pack(0.0))
        self.assertEqual(fresh.gc()["txns_reaped"], 1)
        fresh.close()

    def test_crash_post_commit_and_post_log_recover_atomically(self):
        # 注入点 B（COMMIT 后、日志前）与 C（日志后、PUBLISHED 前）：
        # 重开后整批修订都必须完整可见，且重放幂等不重复发布。
        for point in ("post_commit", "post_log"):
            sub = os.path.join(self.tmp, "crash-" + point)
            self._crash_at_injection_point(point, sub)
            fresh = WaveRepo(sub)
            self.assertEqual(
                [v.vid for v in fresh.list_versions()], [1, 2], point
            )
            self.assertEqual(
                fresh.restore(2),
                b"z" * BLOCK_SIZE + b"B" * (BLOCK_SIZE * 2),
                point,
            )
            fresh.close()
            again = WaveRepo(sub)
            self.assertEqual(
                [v.vid for v in again.list_versions()], [1, 2], point
            )
            again.close()

    def test_base_can_be_deleted_and_gced_while_derivation_waits(self):
        data = b"".join(bytes([i % 256]) * BLOCK_SIZE for i in range(4))
        v1 = self.repo.import_version(data)

        # 另一个本地进程派生 v1 并持有事务等待
        proc = subprocess.Popen(
            [sys.executable, "-P", HELPER, "derive", self.repo_path,
             str(v1)],
            env=dict(os.environ, PYTHONPATH=SRC, WAVESNAP_SRC=SRC),
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        line = proc.stdout.readline().decode().strip()
        self.assertTrue(line.startswith("TXN "))

        # 当前进程删除底稿并完成回收：事务的底稿内容必须被保留
        self.repo.delete_version(v1)
        stats = self.repo.gc()
        # v1 的清单/块同时被存活事务引用，不应被回收
        self.assertEqual(stats["blocks_removed"], 0)

        # 放行等待中的派生进程，它仍能继续并发布
        go = os.path.join(self.repo_path, "GO")
        with open(go, "wb") as f:
            f.write(b"go")
        stdout, stderr = proc.communicate(timeout=30)
        self.assertEqual(proc.returncode, 0, stderr.decode())
        self.assertIn("PUBLISHED", stdout.decode())

        fresh = WaveRepo(self.repo_path)
        versions = fresh.list_versions()
        # v1 仍处于 deleted 状态，新版本可见且可完整恢复
        self.assertEqual([v.vid for v in versions if not v.deleted], [2])
        new_data = fresh.restore(2)
        self.assertEqual(len(new_data), len(data) + 4096)
        self.assertEqual(new_data[4096:], data)
        fresh.close()
        os.remove(go)

    def test_txn_reopened_in_another_process_keeps_committing(self):
        data = b"".join(bytes([i % 256]) * BLOCK_SIZE for i in range(3))
        v1 = self.repo.import_version(data)
        txn = self.repo.derive(v1)
        txn.replace(0, BLOCK_SIZE, b"A" * BLOCK_SIZE)
        v2 = txn.commit()
        tid = txn.tid
        # 注意不 close：模拟进程结束后事务目录带租约留存在磁盘上
        self.repo.close()

        # 全新进程重开同一事务，再提交一批
        out = run_helper("reopen_commit", self.repo_path, tid, 66)
        self.assertIn("PUBLISHED", out)
        fresh = WaveRepo(self.repo_path)
        self.assertEqual(
            [v.vid for v in fresh.list_versions()], [v1, v2, 3]
        )
        restored = fresh.restore(3)
        self.assertEqual(restored[:BLOCK_SIZE], b"B" * BLOCK_SIZE)
        self.assertEqual(restored[BLOCK_SIZE:], data[BLOCK_SIZE:])
        fresh.close()


class TestBackup(TempRepoMixin, unittest.TestCase):
    """连续备份：只读全备 + 追加式增量流，只凭二者即可还原任意时点。"""

    def _backup_root(self):
        return self.repo_path + ".backup"

    def _stream_size(self):
        p = os.path.join(self._backup_root(), "stream.log")
        return os.path.getsize(p) if os.path.exists(p) else 0

    def _full_size(self):
        total = 0
        root = os.path.join(self._backup_root(), "full")
        for dp, _ds, fs in os.walk(root):
            for n in fs:
                total += os.path.getsize(os.path.join(dp, n))
        return total

    def test_full_snapshot_is_read_only_after_first_change(self):
        data = bytes(range(256)) * 64
        self.repo.import_version(data)
        self.assertTrue(self.repo.backup.has_full())
        root = os.path.join(self._backup_root(), "full")
        modes = []
        for dp, _ds, fs in os.walk(root):
            for n in fs:
                modes.append(os.stat(os.path.join(dp, n)).st_mode & 0o222)
        self.assertTrue(modes)
        self.assertTrue(all(m == 0 for m in modes),
                        "全备文件必须全部只读")

    def test_each_publish_and_delete_appends_to_stream(self):
        data = b"".join(bytes([i]) * BLOCK_SIZE for i in range(4))
        v1 = self.repo.import_version(data)
        self.assertEqual([p.vid for p in self.repo.backup_points()], [v1])
        txn = self.repo.derive(v1)
        txn.replace(0, BLOCK_SIZE, b"R" * BLOCK_SIZE)
        v2 = txn.commit()
        txn.replace(0, BLOCK_SIZE, b"S" * BLOCK_SIZE)
        v3 = txn.commit()
        txn.close()
        self.repo.delete_version(v1)
        points = self.repo.backup_points()
        self.assertEqual([(p.op, p.vid) for p in points],
                         [("import", 1), ("edit", 2), ("edit", 3),
                          ("delete", 1)])
        # 父版本链条完整
        self.assertIsNone(points[0].parent)
        self.assertEqual(points[1].parent, 1)
        self.assertEqual(points[2].parent, 2)
        self.assertEqual(points[0].length, len(data))
        self.assertGreater(self._stream_size(), 0)

    def test_restore_recreates_each_point_by_full_plus_stream_only(self):
        data = b"".join(bytes([i]) * BLOCK_SIZE for i in range(4))
        v1 = self.repo.import_version(data)
        txn = self.repo.derive(v1)
        txn.insert(0, b"HEAD" * 4)
        v2 = txn.commit()
        txn.replace(100, 8, b"CHANGED!")
        v3 = txn.commit()
        txn.close()
        self.repo.delete_version(v1)

        expected = {
            1: data,
            2: b"HEAD" * 4 + data,
            3: (b"HEAD" * 4 + data)[:100] + b"CHANGED!"
               + (b"HEAD" * 4 + data)[108:],
        }
        # 只凭备份目录恢复：先把原仓库整体移走，确保不再引用它的任何字节。
        moved = self.repo_path + ".moved"
        self.repo.close()
        shutil.move(self.repo_path, moved)
        opener = WaveRepo(moved, enable_backup=False,
                          backup_root=self._backup_root())
        try:
            for seq in (1, 2, 3, 4):
                dest = os.path.join(self.tmp, "restore-%d" % seq)
                point = opener.backup_restore(dest, upto=seq)
                rr = point.open()
                try:
                    live = {v.vid for v in rr.list_versions()}
                    if seq == 4:  # 删除后 v1 不可见
                        self.assertNotIn(1, live)
                        self.assertEqual(live, {2, 3})
                        for vid in (2, 3):
                            self.assertEqual(rr.restore(vid), expected[vid])
                    else:
                        for vid, want in expected.items():
                            if vid <= seq:
                                self.assertEqual(rr.restore(vid), want,
                                                 "upto=%d v%d" % (seq, vid))
                finally:
                    rr.close()
        finally:
            opener.close()

    def test_default_restore_falls_back_when_tail_is_partial(self):
        v1 = self.repo.import_version(b"x" * BLOCK_SIZE * 2)
        txn = self.repo.derive(v1)
        txn.replace(0, 8, b"AAAAAAAA")
        v2 = txn.commit()
        txn.replace(0, 8, b"BBBBBBBB")
        v3 = txn.commit()
        txn.close()

        stream = os.path.join(self._backup_root(), "stream.log")
        whole = open(stream, "rb").read()
        # 追加一个只有半截的帧，模拟“末次变更只收到一部分”。
        with open(stream, "ab") as f:
            f.write(b"WSB1" + struct.pack(">II", 4096, 0xDEADBEEF) + b"torn")
        recs, valid = self.repo.backup.read_records()
        self.assertEqual(valid, len(whole))
        self.assertEqual(recs[-1]["vid"], v3)

        dest = os.path.join(self.tmp, "torn-restore")
        point = self.repo.backup_restore(dest)
        self.assertEqual(point.vid, v3)  # 回退到上一个完整时点
        rr = point.open()
        try:
            self.assertEqual(rr.restore(v3), b"BBBBBBBB" + b"x" * (BLOCK_SIZE * 2 - 8))
        finally:
            rr.close()

    def test_corrupt_frame_middle_falls_back_to_previous(self):
        v1 = self.repo.import_version(b"y" * BLOCK_SIZE)
        txn = self.repo.derive(v1)
        txn.replace(0, 4, b"AAAA")
        v2 = txn.commit()
        txn.close()
        recs, valid = self.repo.backup.read_records()
        self.assertEqual(recs[-1]["vid"], v2)
        # 破坏最后一个完整帧的 CRC：应回退到前一个完整记录（导入）。
        stream = os.path.join(self._backup_root(), "stream.log")
        raw = bytearray(open(stream, "rb").read())
        raw[-1] ^= 0xFF
        with open(stream, "wb") as f:
            f.write(raw)
        point = self.repo.backup_restore(os.path.join(self.tmp, "c"))
        self.assertEqual(point.vid, v1)
        self.assertEqual(point.op, "import")

    def test_backup_survives_repo_delete_and_full_restore(self):
        data = os.urandom(BLOCK_SIZE * 3)
        v1 = self.repo.import_version(data)
        txn = self.repo.derive(v1)
        txn.insert(0, b"PRE")
        v2 = txn.commit()
        txn.close()
        self.repo.close()
        # 波形库被整体回收/丢失
        shutil.rmtree(self.repo_path)
        self.assertFalse(os.path.exists(self.repo_path))
        # 只凭备份目录恢复（用一个指向不存在路径的实例读取备份）
        opener = WaveRepo(self.repo_path + "-gone", enable_backup=False,
                          backup_root=self._backup_root())
        try:
            point = opener.backup_restore(
                os.path.join(self.tmp, "recovered"))
            rr = point.open()
            try:
                self.assertEqual(rr.restore(v2), b"PRE" + data)
            finally:
                rr.close()
        finally:
            opener.close()
        self.repo = WaveRepo(os.path.join(self.tmp, "placeholder"))

    def test_trim_is_recorded_and_restorable(self):
        data = b"".join(bytes([i]) * BLOCK_SIZE for i in range(5))
        v1 = self.repo.import_version(data)
        man = self.repo.get_manifest(v1)
        bid = man.entries[2][0]
        os.remove(self.repo.store.object_path(
            self.repo.store.block_digest(bid)))
        v2 = self.repo.trim(v1)
        points = self.repo.backup_points()
        self.assertEqual(points[-1].op, "trim")
        self.assertEqual(points[-1].vid, v2)
        self.assertEqual(points[-1].parent, v1)
        self.assertTrue(points[-1].flags & 1)
        point = self.repo.backup_restore(os.path.join(self.tmp, "trim-rst"))
        rr = point.open()
        try:
            self.assertEqual(rr.restore(v2),
                             data[:2 * BLOCK_SIZE] + data[3 * BLOCK_SIZE:])
        finally:
            rr.close()

    def test_two_processes_branch_from_same_base(self):
        self.repo.import_version(bytes(range(256)) * 64)
        self.repo.close()
        env = dict(os.environ, PYTHONPATH=SRC, WAVESNAP_SRC=SRC)
        procs = [
            subprocess.Popen(
                [sys.executable, "-P", HELPER, "branch_commit",
                 self.repo_path, "a"],
                env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            ),
            subprocess.Popen(
                [sys.executable, "-P", HELPER, "branch_commit",
                 self.repo_path, "b"],
                env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            ),
        ]
        outs = []
        for p in procs:
            out, err = p.communicate(timeout=30)
            self.assertEqual(p.returncode, 0, err.decode())
            outs.append(out.decode().strip())
        self.repo = WaveRepo(self.repo_path)
        # 两个分支版本共享底稿 v1，父版本都是 1
        branches = [v for v in self.repo.list_versions() if v.parent == 1]
        self.assertEqual(len(branches), 2)
        point = self.repo.backup_restore(os.path.join(self.tmp, "branch-rst"))
        rr = point.open()
        try:
            heads = {}
            for v in rr.list_versions():
                if v.parent == 1:
                    heads[v.vid] = rr.read_range(v.vid, 0, 4)
            self.assertEqual(sorted(heads.values()), [b"AAAA", b"BBBB"])
        finally:
            rr.close()

    def test_full_backup_is_shared_read_only_by_two_open_repos(self):
        self.repo.import_version(b"z" * BLOCK_SIZE * 2)
        second = WaveRepo(self.repo_path)
        try:
            self.assertTrue(self.repo.backup.has_full())
            self.assertTrue(second.backup.has_full())
            self.assertEqual(self.repo.backup.full_dir,
                             second.backup.full_dir)
        finally:
            second.close()


class TestBackupBudget(unittest.TestCase):
    """硬性指标：全备之外所需的备份数据合计 ≤ 1 MiB。"""

    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="wavesnap-bkbudget-")
        cls.repo_path = os.path.join(cls.tmp, "repo")
        repo = WaveRepo(cls.repo_path)
        wave = fixtures.make_wave()
        v1 = repo.import_version(wave)
        txn = repo.derive(v1)
        txn.insert(0, fixtures.make_insert_blob())
        txn.commit()
        for i, pos in enumerate(fixtures.replacement_positions()):
            txn.replace(pos, fixtures.REPLACE_SIZE,
                        fixtures.make_replacement_blob(i))
            txn.commit()
        txn.close()
        # 删除部分旧版本，确保删除也进入备份流
        vids = [v.vid for v in repo.list_versions()]
        for vid in vids[:-3]:
            repo.delete_version(vid)
        repo.gc()
        cls.final_vid = max(v.vid for v in repo.list_versions())
        cls.points = repo.backup_points()
        cls.root = cls.repo_path + ".backup"
        repo.close()

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def test_01_non_full_backup_bytes_within_budget(self):
        full_prefix = os.path.join(self.root, "full") + os.sep
        total = 0
        for dp, _ds, fs in os.walk(self.root):
            for n in fs:
                path = os.path.join(dp, n)
                if path.startswith(full_prefix):
                    continue
                total += os.path.getsize(path)
        print("\n[备份] 全备之外备份数据合计 %.1f KiB（上限 1024 KiB）"
              % (total / 1024))
        self.assertLessEqual(total, 1024 * 1024)

    def test_02_restore_uses_only_full_and_stream(self):
        # 快照 + 流足以还原最后时点的版本号、父版本与波形内容
        repo = WaveRepo(self.repo_path, enable_backup=False)
        try:
            point = repo.backup_restore(os.path.join(self.tmp, "final"))
        finally:
            repo.close()
        rr = point.open()
        try:
            self.assertEqual(point.op, "delete")
            self.assertEqual(rr.restore(self.final_vid),
                             fixtures.expected_final_wave())
            self.assertNotIn(1, {v.vid for v in rr.list_versions()})
        finally:
            rr.close()


class TestResourceBudget(unittest.TestCase):
    """固定种子资源开销测试（题目硬性指标）。

    不使用 TempRepoMixin：两个测试方法必须共享同一个类级仓库目录。
    """

    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="wavesnap-res-")
        cls.repo_path = os.path.join(cls.tmp, "repo")
        cls.baseline_size = fixtures.WAVE_SIZE
        cls.version_pairs = []  # (vid, 期望内容)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def test_01_fixed_seed_workload_and_repo_growth(self):
        repo = WaveRepo(self.repo_path)
        wave = fixtures.make_wave()
        t0 = time.time()

        v1 = repo.import_version(wave)
        self.assertEqual(v1, 1)
        current = bytearray(wave)
        self.version_pairs.append((v1, bytes(current)))

        txn = repo.derive(v1)
        # 开头插入 4 KiB，保留一版
        ins = fixtures.make_insert_blob()
        txn.insert(0, ins)
        current[0:0] = ins
        v2 = txn.commit()
        self.version_pairs.append((v2, bytes(current)))

        # 32 次不同位置的 4 KiB 等长替换，每步保留一版
        for i, pos in enumerate(fixtures.replacement_positions()):
            blob = fixtures.make_replacement_blob(i)
            txn.replace(pos, fixtures.REPLACE_SIZE, blob)
            current[pos:pos + fixtures.REPLACE_SIZE] = blob
            vid = txn.commit()
            self.version_pairs.append((vid, bytes(current)))
        txn.close()

        self.assertEqual(len(self.version_pairs), 34)
        # 最终版本全量内容正确
        self.assertEqual(repo.restore(34), fixtures.expected_final_wave())

        total = repo_size(self.repo_path)
        growth = total - self.baseline_size
        print("\n[资源] 仓库总大小 %.2f MiB，相对初版增长 %.2f KiB（上限 2048 KiB）"
              % (total / 1024 / 1024, growth / 1024))
        self.assertLessEqual(
            growth, fixtures.MAX_REPO_GROWTH,
            "仓库增长 %d 字节超过预算 %d" % (growth, fixtures.MAX_REPO_GROWTH),
        )
        print("[资源] 工作负载构建耗时 %.2fs" % (time.time() - t0))
        repo.close()

    def test_02_range_read_amplification_in_new_process(self):
        # 从全新进程恢复若干版本的若干 4 KiB 区间，统计实际读入正文
        rng = __import__("random").Random(fixtures.SEED + 7)
        checks = []
        for vid, expected in self.version_pairs[::8]:
            for _ in range(2):
                pos = rng.randrange(0, len(expected) - BLOCK_SIZE)
                pos -= pos % BLOCK_SIZE
                checks.append((vid, pos, pos + BLOCK_SIZE, expected))
        # 加上首尾边界
        vid, expected = self.version_pairs[-1]
        checks.append((vid, 0, BLOCK_SIZE, expected))
        checks.append((vid, len(expected) - BLOCK_SIZE, len(expected),
                       expected))

        max_read = 0
        for vid, start, end, expected in checks:
            out = run_helper("range_read", self.repo_path, vid, start, end)
            stats = json.loads(out)
            max_read = max(max_read, stats["bytes_read"])
            self.assertEqual(stats["length"], BLOCK_SIZE)
            want = hashlib.sha256(expected[start:end]).hexdigest()
            self.assertEqual(stats["sha256"], want,
                             "v%d [%d,%d) 内容不匹配" % (vid, start, end))
        print("[资源] 区间恢复最大实际读入 %.2f KiB（上限 256 KiB，含校验/解码）"
              % (max_read / 1024))
        self.assertLessEqual(
            max_read, fixtures.MAX_RANGE_READ_BYTES,
            "区间恢复读入 %d 字节超过预算 %d"
            % (max_read, fixtures.MAX_RANGE_READ_BYTES),
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
