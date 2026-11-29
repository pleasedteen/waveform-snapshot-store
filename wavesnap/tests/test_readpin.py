"""读固定与后台回收并发的本地多进程测试。

覆盖需求：

1. 后台清理（delete_version + gc）不能打断已选定版本的校验、完整恢复或区间
   恢复——这些读按固定时的原快照完成；
2. 即使读进程被暂停（SIGSTOP / 接缝挂起），另一个进程也能删除该版本并完成
   回收，释放其他无引用正文，且不会被读阻塞；
3. 墓碑提交后，连早先打开的实例发起的“新读”也要返回版本不存在；
4. 原读正常结束（pin 被删除）或进程被强杀（遗留 pin）后，下一次回收就能
   释放它独占的数据；
5. 保留既有损坏报告语义与区间读量预算（后者由 TestResourceBudget 继续保证）。

全部测试都是纯本地多进程（subprocess + 信号/文件信号），无网络、无第三方依赖。
"""

import hashlib
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from wavesnap import CorruptionError, NotFound, WaveRepo, repo_size  # noqa: E402
from wavesnap import pins as pins_mod  # noqa: E402
from wavesnap.blockstore import BLOCK_SIZE  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
HELPER = os.path.join(HERE, "_helper.py")
SRC = os.path.dirname(HERE)


def _env(pause_dir=None):
    env = dict(os.environ)
    env["PYTHONPATH"] = SRC
    env["WAVESNAP_SRC"] = SRC
    if pause_dir:
        env["WAVESNAP_READ_PAUSE_DIR"] = pause_dir
    return env


def _start_helper(mode, repo_path, *args, pause_dir=None):
    return subprocess.Popen(
        [sys.executable, "-P", HELPER, mode, repo_path, *map(str, args)],
        env=_env(pause_dir),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


def _wait_marker(marker, timeout=10.0):
    deadline = time.time() + timeout
    while not os.path.exists(marker):
        if time.time() > deadline:
            raise AssertionError("等待挂起标记超时: %s" % marker)
        time.sleep(0.02)


def _count_block_files(repo_path):
    blocks = os.path.join(repo_path, "blocks")
    total = 0
    for _dirpath, _dirs, files in os.walk(blocks):
        total += sum(1 for n in files if not n.endswith(".tmp"))
    return total


def _pin_files(repo_path):
    pdir = os.path.join(repo_path, "pins")
    if not os.path.isdir(pdir):
        return []
    return [n for n in os.listdir(pdir) if n.endswith(".pin")]


class TestReadPinGCSafety(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wavesnap-pin-")
        self.repo_path = os.path.join(self.tmp, "repo")
        self.pause_dir = os.path.join(self.tmp, "pause")
        os.makedirs(self.pause_dir, exist_ok=True)
        self.repo = WaveRepo(self.repo_path)
        # 8 个互不相同的 4 KiB 块，便于判断“独占数据”是否被释放。
        self.data = b"".join(
            bytes([i % 256]) * BLOCK_SIZE for i in range(8)
        )
        self.v1 = self.repo.import_version(self.data)
        # 第二个版本只替换首块，其余 7 块与 v1 共享；v1 的首块是其独占数据。
        txn = self.repo.derive(self.v1)
        txn.replace(0, BLOCK_SIZE, b"Z" * BLOCK_SIZE)
        self.v2 = txn.commit()
        txn.close()
        v1_man = self.repo.get_manifest(self.v1)
        self.v1_first_bid = v1_man.entries[0][0]
        self.v1_first_path = self.repo.store.object_path(
            self.repo.store.block_digest(self.v1_first_bid)
        )

    def tearDown(self):
        self.repo.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    # ------------------------------------------------------------ 进程内基础
    def test_pin_protects_blocks_while_alive_and_releases_after(self):
        before = _count_block_files(self.repo_path)
        pin = self.repo.pin_version(self.v1)
        self.assertTrue(os.path.exists(pin.path))
        # pin 登记了清单与全部块 id
        self.assertEqual(len(pin.block_ids), len(self.data) // BLOCK_SIZE)

        # 即便写墓碑并回收，存活 pin 仍钉住快照，块一个都不能少
        self.repo.delete_version(self.v1)
        stats = self.repo.gc()
        self.assertEqual(stats["pins_reaped"], 0)
        self.assertEqual(_count_block_files(self.repo_path), before)
        self.assertTrue(os.path.exists(self.v1_first_path))

        # 读按原快照完成
        man = pin.manifest
        self.assertEqual(man.length, len(self.data))
        pin.release()
        self.assertFalse(os.path.exists(pin.path))

        # pin 释放后下一次回收即可释放 v1 独占的首块
        stats2 = self.repo.gc()
        self.assertGreaterEqual(stats2["blocks_removed"], 1)
        self.assertFalse(os.path.exists(self.v1_first_path))

    def test_gc_reaps_stale_pin_of_dead_pid(self):
        pin = self.repo.pin_version(self.v1)
        # 伪造一个必然不存在的 pid 的遗留 pin（模拟强杀后未清理的 pin）
        block_ids = [bid for bid, _ in pin.manifest.entries]
        stale = pins_mod.create_pin(
            self.repo.store.pins_dir,
            pin.manifest_name,
            block_ids,
            durable=False,
        )
        # 把 pid 字段改写成一个无效 pid，保留文件其余结构合法。
        # HEADER = magic(8) pid(u32) born_time(double) digest(32) count(u32)
        import struct
        pid_off = 8
        with open(stale.path, "rb") as f:
            blob = bytearray(f.read())
        struct.pack_into(">I", blob, pid_off, 2147400000)
        with open(stale.path, "wb") as f:
            f.write(blob)
        self.repo.delete_version(self.v1)
        stats = self.repo.gc()
        # 无效 pid 的 pin 被回收；当前进程自己的 pin 仍然存活
        self.assertGreaterEqual(stats["pins_reaped"], 1)
        self.assertTrue(os.path.exists(pin.path))
        pin.release()

    def test_tombstone_visible_to_long_lived_instance_new_read(self):
        # 同一进程内的长寿命实例：先打开/读取成功，再由另一实例写墓碑，
        # 原实例随后的“新读”必须立即 NotFound，无需重开。
        self.assertEqual(self.repo.verify(self.v1), [])
        other = WaveRepo(self.repo_path)
        other.delete_version(self.v1)
        other.close()
        self.assertFalse(self.repo.exists(self.v1))
        with self.assertRaises(NotFound):
            self.repo.verify(self.v1)
        with self.assertRaises(NotFound):
            self.repo.restore(self.v1)
        with self.assertRaises(NotFound):
            self.repo.read_range(self.v1, 0, 4)
        # 现存的 v2 不受影响
        self.assertEqual(self.repo.verify(self.v2), [])

    def test_pin_creation_rejects_version_deleted_in_the_race_window(self):
        # 直接验证 pin_version 的后置复查：墓碑先于 pin 落盘后的复查被看到。
        other = WaveRepo(self.repo_path)
        other.delete_version(self.v1)
        other.close()
        with self.assertRaises(NotFound):
            self.repo.pin_version(self.v1)
        # 失败的 pin 不应留下垃圾
        self.assertEqual(_pin_files(self.repo_path), [])

    # ------------------------------------------------------------ 多进程：挂起读
    def _run_paused_reader_survives_gc(self, op, *op_args):
        """读进程在固定建立后挂起；父进程并发删除 v1 并回收，再放行。

        读 pin 住的 v1 快照必须完整保留，放行后读成功并按原快照返回。
        """
        proc = _start_helper(
            "pinned_op", self.repo_path, self.v1, op, *op_args,
            pause_dir=self.pause_dir,
        )
        marker = os.path.join(self.pause_dir, str(proc.pid))
        try:
            _wait_marker(marker)
            # 此刻读已选定 v1 并建立 pin、尚未读块；并发删除并回收。
            self.repo.delete_version(self.v1)
            stats = self.repo.gc()
            # v1 的块被存活 pin 引用，本次回收不能动它们
            self.assertTrue(os.path.exists(self.v1_first_path))
            self.assertEqual(stats["pins_reaped"], 0)
        finally:
            os.remove(marker)  # 放行挂起的读
        stdout, stderr = proc.communicate(timeout=30)
        self.assertEqual(proc.returncode, 0, stderr.decode())
        out = json.loads(stdout.decode())
        self.assertTrue(out["ok"])
        return out

    def test_paused_verify_survives_concurrent_delete_and_gc(self):
        out = self._run_paused_reader_survives_gc("verify")
        self.assertEqual(out["bad_ranges"], [])

    def test_paused_restore_survives_concurrent_delete_and_gc(self):
        out = self._run_paused_reader_survives_gc("restore")
        self.assertEqual(out["length"], len(self.data))
        self.assertEqual(
            out["sha256"], hashlib.sha256(self.data).hexdigest()
        )

    def test_paused_range_read_survives_concurrent_delete_and_gc(self):
        start, end = BLOCK_SIZE, BLOCK_SIZE * 3
        out = self._run_paused_reader_survives_gc(
            "range", start, end
        )
        self.assertEqual(
            out["sha256"],
            hashlib.sha256(self.data[start:end]).hexdigest(),
        )

    def test_paused_reader_does_not_block_gc_and_other_data_is_freed(self):
        # 读 v1 挂起时，回收仍能完成，并释放“无引用”的正文（v1/v2 之外的
        # 孤立块），证明读不阻塞回收、只保护自己 pin 住的快照。
        proc = _start_helper(
            "pinned_op", self.repo_path, self.v1, "restore",
            pause_dir=self.pause_dir,
        )
        marker = os.path.join(self.pause_dir, str(proc.pid))
        try:
            _wait_marker(marker)
            # 造一个不被任何版本/pin 引用的孤儿块文件
            orphan_dir = os.path.join(self.repo_path, "blocks", "cd")
            os.makedirs(orphan_dir, exist_ok=True)
            orphan = os.path.join(orphan_dir, "cd" * 32)
            with open(orphan, "wb") as f:
                f.write(b"orphan" * 1000)
            t0 = time.time()
            stats = self.repo.gc()  # 必须在读者挂起期间顺利完成
            self.assertLess(time.time() - t0, 10.0)
            self.assertGreaterEqual(stats["orphan_files_removed"], 1)
            self.assertFalse(os.path.exists(orphan))
            # pin 住的快照仍在
            self.assertTrue(os.path.exists(self.v1_first_path))
        finally:
            os.remove(marker)
        stdout, stderr = proc.communicate(timeout=30)
        self.assertEqual(proc.returncode, 0, stderr.decode())

    def test_sigstop_reader_blocks_nothing_but_its_snapshot_is_kept(self):
        # 用真实 SIGSTOP（而非接缝）暂停读进程：它不持锁，GC 照常完成；
        # 进程仍存活，其 pin 保护的快照在 SIGCONT 后可完整读取。
        proc = _start_helper(
            "pinned_op", self.repo_path, self.v1, "restore",
            pause_dir=self.pause_dir,
        )
        marker = os.path.join(self.pause_dir, str(proc.pid))
        try:
            _wait_marker(marker)
            os.kill(proc.pid, signal.SIGSTOP)
            time.sleep(0.3)  # 确保已停止
            self.assertEqual(proc.poll(), None)  # 仍在运行（被停止）
            self.repo.delete_version(self.v1)
            stats = self.repo.gc()  # 不得因 SIGSTOP 读者而阻塞
            self.assertEqual(stats["pins_reaped"], 0)
            self.assertTrue(os.path.exists(self.v1_first_path))
            # 先放行接缝，再 SIGCONT 让它继续读块
            os.remove(marker)
            os.kill(proc.pid, signal.SIGCONT)
        finally:
            if proc.poll() is None:
                try:
                    os.kill(proc.pid, signal.SIGCONT)
                except ProcessLookupError:
                    pass
        stdout, stderr = proc.communicate(timeout=30)
        self.assertEqual(proc.returncode, 0, stderr.decode())
        out = json.loads(stdout.decode())
        self.assertEqual(
            out["sha256"], hashlib.sha256(self.data).hexdigest()
        )

    # ------------------------------------------------------------ 多进程：强杀
    def test_killed_reader_pin_reaped_and_exclusive_data_freed(self):
        # 读进程固定后被 SIGKILL：遗留 pin 在下次 GC 被识别为死进程并回收，
        # v1 独占数据随之释放。
        proc = _start_helper(
            "pinned_op", self.repo_path, self.v1, "restore",
            pause_dir=self.pause_dir,
        )
        marker = os.path.join(self.pause_dir, str(proc.pid))
        _wait_marker(marker)
        self.assertEqual(len(_pin_files(self.repo_path)), 1)
        proc.kill()
        proc.wait()
        proc.stdout.close()
        proc.stderr.close()
        # pin 文件残留（来不及删除），但进程已死
        self.assertEqual(len(_pin_files(self.repo_path)), 1)
        self.repo.delete_version(self.v1)
        stats = self.repo.gc()
        self.assertGreaterEqual(stats["pins_reaped"], 1)
        self.assertEqual(_pin_files(self.repo_path), [])
        self.assertFalse(os.path.exists(self.v1_first_path))
        # 共享块仍由 v2 保留，v2 完好
        self.assertEqual(self.repo.verify(self.v2), [])

    def test_normal_reader_leaves_no_pin_and_data_reclaimable(self):
        # 正常结束的读会删除自己的 pin；之后删除+回收立即释放独占数据。
        proc = _start_helper(
            "pinned_op", self.repo_path, self.v1, "verify",
            pause_dir=self.pause_dir,
        )
        marker = os.path.join(self.pause_dir, str(proc.pid))
        _wait_marker(marker)
        os.remove(marker)
        stdout, stderr = proc.communicate(timeout=30)
        self.assertEqual(proc.returncode, 0, stderr.decode())
        self.assertEqual(_pin_files(self.repo_path), [])
        self.repo.delete_version(self.v1)
        stats = self.repo.gc()
        self.assertEqual(stats["pins_reaped"], 0)
        self.assertFalse(os.path.exists(self.v1_first_path))

    # ------------------------------------------------------------ 多进程：墓碑可见性
    def test_earlier_opened_instance_new_read_fails_after_tombstone(self):
        for op, args in (("verify", ()), ("restore", ()),
                         ("range", (BLOCK_SIZE, BLOCK_SIZE * 2))):
            with self.subTest(op=op):
                self._tombstone_visibility_one(op, args)

    def _tombstone_visibility_one(self, op, args):
        # 每个子测试用独立仓库：墓碑是一次性的，不能跨子测试复用。
        sub_tmp = tempfile.mkdtemp(prefix="wavesnap-tomb-", dir=self.tmp)
        sub_repo_path = os.path.join(sub_tmp, "repo")
        try:
            setup = WaveRepo(sub_repo_path)
            vid = setup.import_version(self.data)
            setup.close()

            proc = _start_helper(
                "read_after_tomb", sub_repo_path, vid, op, *args
            )
            ready = os.path.join(sub_repo_path, "READER_READY")
            go = os.path.join(sub_repo_path, "READER_GO")
            try:
                _wait_marker(ready)
                # 读进程已早先打开仓库并确认版本存在，现在写墓碑
                deleter = WaveRepo(sub_repo_path)
                deleter.delete_version(vid)
                deleter.close()
                with open(go, "wb") as f:
                    f.write(b"go")
                _stdout, stderr = proc.communicate(timeout=30)
                self.assertEqual(proc.returncode, 2, stderr.decode())
            finally:
                for p in (ready, go):
                    if os.path.exists(p):
                        os.remove(p)
        finally:
            shutil.rmtree(sub_tmp, ignore_errors=True)

    # ------------------------------------------------------------ 损坏报告不回归
    def test_corruption_reporting_unchanged_under_pin(self):
        # 删除一个块制造损坏：verify/restore/read_range 的报告语义保持不变。
        man = self.repo.get_manifest(self.v1)
        bad_bid = man.entries[2][0]
        os.remove(self.repo.store.object_path(
            self.repo.store.block_digest(bad_bid)))
        b0, b1 = 2 * BLOCK_SIZE, 3 * BLOCK_SIZE
        self.assertEqual(self.repo.verify(self.v1), [(b0, b1)])
        with self.assertRaises(CorruptionError) as ctx:
            self.repo.restore(self.v1)
        self.assertEqual(ctx.exception.bad_ranges, [(b0, b1)])
        with self.assertRaises(CorruptionError) as ctx:
            self.repo.read_range(self.v1, b0 - 1, b1 + 1)
        self.assertEqual(ctx.exception.bad_ranges, [(b0, b1)])
        # 两侧完好区间仍可单独恢复
        self.assertEqual(
            self.repo.read_range(self.v1, 0, b0), self.data[:b0]
        )
        self.assertEqual(
            self.repo.read_range(self.v1, b1, len(self.data)),
            self.data[b1:],
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
