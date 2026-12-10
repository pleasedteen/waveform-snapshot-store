"""回归测试：发布进程中途退出后的恢复与长打开实例 GC 的组合场景。

覆盖题目描述的完整交错时序（对 ``post_commit`` 与 ``post_log`` 两个崩溃
注入点各跑一遍）：

1. 发布进程在 COMMIT 后（或版本日志追加后）被强制终止；
2. 第一次全新重开幂等补发布，完整恢复新版（原编号、原内容）；
3. 一个早就打开仓库、内存状态已过期的实例执行 ``gc``：不得删除已恢复
   版本的清单与块，且能回收另一个已删除版本独占的 4 MiB 波形
   （仓库文件总长度至少减少 3.75 MiB）；
4. 另有一笔派生早已启动、底稿已写墓碑、租约有效并仍在等待，GC 必须
   保留其底稿引用，GC 本身正常完成；
5. 放行等待中的派生后，它必须发布一个编号独立（不与已恢复版本撞号）
   的新版本，且此后所有已确认/已恢复版本的编号与内容均不变。
"""

import os
import shutil
import struct
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.dirname(HERE)
HELPER = os.path.join(HERE, "_helper.py")

sys.path.insert(0, SRC)

from wavesnap import WaveRepo, repo_size  # noqa: E402
from wavesnap.blockstore import BLOCK_SIZE  # noqa: E402

COMMIT_FMT = struct.Struct(">II32s")


def _helper_env():
    env = dict(os.environ)
    env["PYTHONPATH"] = SRC
    env["WAVESNAP_SRC"] = SRC
    return env


def _kill_if_alive(proc):
    if proc.poll() is None:
        proc.kill()
        proc.wait()


class TestRecoveryResumeScenario(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wavesnap-resume-")
        self.repo_path = os.path.join(self.tmp, "repo")
        # 长生命周期句柄：setUp 即打开，之后所有夹具版本都经它写入，
        # 但其他进程的崩溃发布/补发布对它是未知的——模拟“早已打开仓库
        # 的另一进程”的过期内存状态。
        self.repo = WaveRepo(self.repo_path)
        self._procs = []

    def tearDown(self):
        for proc in self._procs:
            _kill_if_alive(proc)
        try:
            self.repo.close()
        except Exception:
            pass
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _spawn(self, *cmd):
        proc = subprocess.Popen(
            list(cmd),
            env=_helper_env(),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        self._procs.append(proc)
        return proc

    def _run_point(self, point):
        rp = self.repo_path

        # v1：崩溃发布进程的底稿（2 x 4 KiB）
        v_crash_base = self.repo.import_version(b"B" * BLOCK_SIZE * 2)
        # v2：已删除且独占 4 MiB 随机波形的版本（1024 个互不相同的块）
        v_big = self.repo.import_version(os.urandom(1024 * BLOCK_SIZE))
        # v3：等待中派生的底稿（4 x 4 KiB）
        wait_data = b"".join(
            bytes([i % 256]) * BLOCK_SIZE for i in range(4)
        )
        v_wait_base = self.repo.import_version(wait_data)

        # 先启动等待派生（此时底稿仍存在，derive 才能通过校验）。
        wait_proc = self._spawn(
            sys.executable, "-P", HELPER, "derive", rp, str(v_wait_base)
        )
        line = wait_proc.stdout.readline().decode().strip()
        self.assertTrue(line.startswith("TXN "), line)

        # 随后删除等待派生的底稿与独占 4 MiB 的版本。
        self.repo.delete_version(v_big)
        self.repo.delete_version(v_wait_base)
        size_before_gc = repo_size(rp)

        # 发布进程在提交中途于指定注入点退出。
        crash = self._spawn(
            sys.executable, "-P", HELPER, "crash_post_commit",
            rp, str(v_crash_base), point,
        )
        _out, err = crash.communicate(timeout=30)
        self.assertEqual(crash.returncode, 17, err.decode())

        # 从 COMMIT 标记读出崩溃批次预分配的新版本号。
        v_rec = None
        txn_root = os.path.join(rp, "txn")
        for name in sorted(os.listdir(txn_root)):
            commit_path = os.path.join(txn_root, name, "%012d" % 0, "COMMIT")
            if os.path.exists(commit_path):
                with open(commit_path, "rb") as f:
                    _base, v_rec, _mhash = COMMIT_FMT.unpack(f.read())
        self.assertIsNotNone(v_rec)
        expected_rec = b"z" * BLOCK_SIZE + b"B" * (BLOCK_SIZE * 2)

        # 第一次重开：幂等补发布并完整恢复新版。
        fresh = WaveRepo(rp)
        try:
            self.assertEqual(fresh.restore(v_rec), expected_rec)
        finally:
            fresh.close()

        # 早已打开的实例执行回收：必须以最新持久状态为存活根集合。
        stats = self.repo.gc()
        freed = size_before_gc - repo_size(rp)
        self.assertGreaterEqual(
            freed, int(3.75 * 1024 * 1024),
            "回收减少 %d 字节（%.3f MiB），stats=%s"
            % (freed, freed / 1048576, stats),
        )
        self.assertEqual(stats["blocks_removed"], 1024, stats)
        self.assertEqual(stats["txns_reaped"], 0, stats)

        # 回收后再次重开：每个版本保留原编号与内容。
        again = WaveRepo(rp)
        try:
            self.assertEqual(
                again.restore(v_crash_base), b"B" * BLOCK_SIZE * 2
            )
            self.assertEqual(again.restore(v_rec), expected_rec)
            self.assertFalse(again.exists(v_big))
            self.assertFalse(again.exists(v_wait_base))
        finally:
            again.close()

        # 放行等待中的派生：它接收的是开头 4 KiB 插入修订。
        go_path = os.path.join(rp, "GO")
        with open(go_path, "wb") as f:
            f.write(b"go")
        out, err = wait_proc.communicate(timeout=30)
        self.assertEqual(wait_proc.returncode, 0, err.decode())
        out_text = out.decode()
        self.assertIn("PUBLISHED", out_text)
        w_vid = int(out_text.split("PUBLISHED", 1)[1].split()[0])
        # 必须拿到独立的新编号，而不是复用已恢复版本的编号。
        self.assertGreater(w_vid, v_rec)

        wait_blob = b"concurrent-process-insert"
        expected_wait = (
            wait_blob + b"\x00" * (BLOCK_SIZE - len(wait_blob)) + wait_data
        )

        final = WaveRepo(rp)
        try:
            live_ids = [v.vid for v in final.list_versions()]
            self.assertEqual(live_ids, [v_crash_base, v_rec, w_vid])
            self.assertEqual(final.restore(w_vid), expected_wait)
            self.assertEqual(final.restore(v_rec), expected_rec)
            self.assertEqual(
                final.restore(v_crash_base), b"B" * BLOCK_SIZE * 2
            )
        finally:
            final.close()

    def test_recovery_after_post_commit_then_stale_gc_and_waiter(self):
        self._run_point("post_commit")

    def test_recovery_after_post_log_then_stale_gc_and_waiter(self):
        self._run_point("post_log")


if __name__ == "__main__":
    unittest.main(verbosity=2)
