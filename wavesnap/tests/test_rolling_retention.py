"""题目给定的长期轮换场景回归测试。

覆盖：

* 八份互不相同的 2 MiB 伪随机波形连续换入，每次删除旧版、结束派生并 GC；
* 每个静止点仓库总长度不超过 ``2 MiB + 64 KiB``；
* 最早一份最后作为新版本（v9）换回，内容仍可完整恢复；
* 重开仓库后只有一个未删除最新版，v1..v8 的编号与墓碑仍可列出；
* 最后一批在 PUBLISHED 后、``commit`` 返回前崩溃时，长期打开的回收句柄
  仍能完成恢复与 GC；强制租约过期后空间回到预算内。
"""

import os
import random
import shutil
import struct
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.dirname(HERE)
sys.path.insert(0, SRC)

from wavesnap import WaveRepo, repo_size  # noqa: E402
from wavesnap.repo import LEASE_REC  # noqa: E402

WAVE_SIZE = 2 * 1024 * 1024
BUDGET = WAVE_SIZE + 64 * 1024
SEED = 20261210
HELPER = os.path.join(HERE, "_helper.py")


def make_wave(index):
    return random.Random(SEED + index).randbytes(WAVE_SIZE)


def run_helper(mode, repo_path, *args, crash_expected=False):
    env = dict(os.environ)
    env["PYTHONPATH"] = SRC
    env["WAVESNAP_SRC"] = SRC
    proc = subprocess.run(
        [sys.executable, "-P", HELPER, mode, repo_path, *map(str, args)],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        timeout=180,
    )
    if crash_expected:
        if proc.returncode != 17:
            raise AssertionError(
                "helper %s expected exit 17, got %d\n%s"
                % (mode, proc.returncode, proc.stderr)
            )
        return proc.stdout.strip()

    if proc.returncode != 0:
        raise AssertionError(
            "helper %s failed rc=%d\nstdout=%s\nstderr=%s"
            % (mode, proc.returncode, proc.stdout, proc.stderr)
        )
    return proc.stdout.strip()


def build_eight_versions(repo_path, durable=False):
    """按题目顺序构建 v1..v8；每个旧版删除并 GC 后才进入下一份。"""
    waves = [make_wave(i) for i in range(8)]
    repo = WaveRepo(repo_path, durable=durable)
    try:
        current = repo.import_version(waves[0])
        assert current == 1
        for i in range(1, 8):
            txn = repo.derive(current, lease_ttl=300.0)
            txn.replace(0, WAVE_SIZE, waves[i])
            vid = txn.commit()
            txn.close()
            repo.delete_version(current)
            repo.gc()
            assert repo.restore(vid) == waves[i]
            current = vid
        return waves, current
    finally:
        repo.close()


class TestRollingRetention(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wavesnap-rolling-")
        self.repo_path = os.path.join(self.tmp, "repo")

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_eight_waves_rollover_budget_cycle_and_history(self):
        waves = [make_wave(i) for i in range(8)]
        repo = WaveRepo(self.repo_path, durable=False)
        try:
            current = repo.import_version(waves[0])
            self.assertEqual(current, 1)

            for i in range(1, 8):
                txn = repo.derive(current, lease_ttl=300.0)
                self.assertEqual(repo.get_manifest(current).length, WAVE_SIZE)
                txn.replace(0, WAVE_SIZE, waves[i])
                vid = txn.commit()
                txn.close()

                repo.delete_version(current)
                stats = repo.gc()
                size = repo_size(self.repo_path)
                self.assertLessEqual(
                    size, BUDGET,
                    "wave %d checkpoint size %d > %d; stats=%r"
                    % (i + 1, size, BUDGET, stats),
                )
                self.assertEqual(repo.restore(vid), waves[i])
                current = vid

            # 最早的 W1 内容在 v1 删除/GC 后已从块存储和压缩索引中消失；
            # 现在作为全新的 v9 换回，不能命中失效的进程内去重缓存。
            txn = repo.derive(current, lease_ttl=300.0)
            txn.replace(0, WAVE_SIZE, waves[0])
            final_vid = txn.commit()
            txn.close()
            self.assertEqual(final_vid, 9)

            repo.delete_version(current)
            stats = repo.gc()
            size = repo_size(self.repo_path)
            self.assertLessEqual(size, BUDGET, "final checkpoint too large")
            self.assertEqual(repo.restore(final_vid), waves[0])
            self.assertGreaterEqual(stats["blocks_removed"], 512)
        finally:
            repo.close()

        # 全新进程重开：逻辑上只有一个完整最新版 v9，且按原编号可恢复。
        fresh = WaveRepo(self.repo_path, durable=False)
        try:
            active = fresh.list_versions()
            self.assertEqual([v.vid for v in active], [9])
            self.assertEqual(fresh.restore(9), waves[0])

            history = fresh.list_versions(include_deleted=True)
            self.assertEqual([v.vid for v in history], list(range(1, 10)))
            self.assertEqual([v.deleted for v in history[:8]], [True] * 8)
            self.assertFalse(history[-1].deleted)
            self.assertEqual(history[-1].length, WAVE_SIZE)
        finally:
            fresh.close()

    def test_long_open_reclaimer_recovers_final_crash(self):
        waves, current = build_eight_versions(self.repo_path, durable=False)
        self.assertEqual(current, 8)

        # 回收句柄在最后一次写入前已经长期打开，内存状态停在 v8。
        reclaimer = WaveRepo(self.repo_path, durable=False)
        try:
            # 独立写进程发布最后一批（W1 作为 v9），在 PUBLISHED 后、
            # commit 把版本号返回给调用方之前强制退出。
            run_helper(
                "crash_rolling_final", self.repo_path, 8, SEED,
                crash_expected=True,
            )

            # 长期回收进程不重启，直接 GC：必须重放日志/索引并幂等补状态。
            stats = reclaimer.gc()
            self.assertTrue(stats)
            self.assertEqual([v.vid for v in reclaimer.list_versions()], [9])
            self.assertEqual(reclaimer.restore(9), waves[0])

            # 崩溃写进程的事务租约随后过期；模拟测试中把租约写成已过期，
            # 同一个回收进程再次 GC 即可回收 v8 根和崩溃事务目录。
            txn_dir = os.path.join(self.repo_path, "txn")
            lease_count = 0
            for tid in os.listdir(txn_dir):
                lease_path = os.path.join(txn_dir, tid, "lease")
                if os.path.exists(lease_path):
                    with open(lease_path, "wb") as f:
                        f.write(LEASE_REC.pack(0.0))
                        f.flush()
                        os.fsync(f.fileno())
                    lease_count += 1
            self.assertGreaterEqual(lease_count, 1)

            stats = reclaimer.gc()
            self.assertEqual(stats["txns_reaped"], 1)
            self.assertLessEqual(repo_size(self.repo_path), BUDGET)
            self.assertEqual(reclaimer.restore(9), waves[0])
        finally:
            reclaimer.close()

        # 再以全新进程重开，最终状态仍只有 v9，历史编号和墓碑完整。
        fresh = WaveRepo(self.repo_path)
        try:
            self.assertEqual([v.vid for v in fresh.list_versions()], [9])
            self.assertEqual(fresh.restore(9), waves[0])
            history = fresh.list_versions(include_deleted=True)
            self.assertEqual([v.vid for v in history], list(range(1, 10)))
            self.assertEqual([v.deleted for v in history],
                             [True] * 8 + [False])
        finally:
            fresh.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
