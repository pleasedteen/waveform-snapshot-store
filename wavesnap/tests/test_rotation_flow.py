"""题目场景回归：两个持续运行的进程轮流写入与回收。

场景（与需求逐条对应）：

* 保留一份 1 MiB 底稿 ``v1``；
* 连续 16 轮，每轮导入一份互不相同的 1 MiB 临时波形，写墓碑并由另一个
  长驻回收进程 ``gc``；
* 再用第 0 轮已被回收的 4 KiB 内容替换底稿的一个对齐段，派生发布新版
  ``v18``；
* 最终发布分三种形态验证：正常发布、提交已生效但写入进程未收到回执即
  退出（完整提交后退出 / COMMIT 后崩溃注入），原回收进程都能直接完成
  最后一次回收；
* 回收后仓库总长度相对“仅有底稿”最多增加 64 KiB；
* 重开仓库后底稿与新版逐字节恢复，16 个临时版仍为删除状态，并且还能
  继续派生新版。

直接运行：``python3 -m unittest tests.test_rotation_flow -v``
"""

import os
import random
import shutil
import subprocess
import sys
import tempfile
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.dirname(HERE)
HELPER = os.path.join(HERE, "_rotation_helper.py")

sys.path.insert(0, SRC)

from wavesnap import NotFound, WaveRepo, repo_size  # noqa: E402
from wavesnap.blockstore import BLOCK_SIZE  # noqa: E402

from ._rotation_helper import (  # noqa: E402
    BASE_SEED,
    N_ROUNDS,
    REPLACE_POS,
    ROUND_SEED_BASE,
    WAVE_SIZE,
)

GROWTH_LIMIT = 64 * 1024
EXPECTED_FINAL_VID = 1 + N_ROUNDS + 1  # v1 底稿 + 16 临时版 + 新版 = 18


def make_base_wave():
    return random.Random(BASE_SEED).randbytes(WAVE_SIZE)


def make_reuse_blob():
    """第 0 轮临时波形的第一个 4 KiB 块（与底稿内容不同）。"""
    return random.Random(ROUND_SEED_BASE).randbytes(WAVE_SIZE)[:BLOCK_SIZE]


class RotationCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wavesnap-rotation-")
        self.log_dir = "/tmp/wavesnap-rotation-logs"
        os.makedirs(self.log_dir, exist_ok=True)
        self.procs = []
        self.base_wave = make_base_wave()
        self.reuse = make_reuse_blob()

    def tearDown(self):
        for proc in self.procs:
            try:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=10)
            except Exception:
                pass
        shutil.rmtree(self.tmp, ignore_errors=True)

    # ------------------------------------------------------------ 进程工具
    def _paths(self, tag):
        work = os.path.join(self.tmp, tag, "work")
        repo = os.path.join(self.tmp, tag, "repo")
        os.makedirs(os.path.join(work, "sig"), exist_ok=True)
        return repo, work

    def _env(self):
        env = dict(os.environ)
        env["PYTHONPATH"] = SRC
        env["WAVESNAP_SRC"] = SRC
        return env

    def _spawn(self, *args):
        mode = str(args[0]) if args else "proc"
        log_path = os.path.join(
            self.log_dir, "%s-%s-%d.err" % (
                self._testMethodName[:20], mode, len(self.procs)))
        err_f = open(log_path, "wb")
        proc = subprocess.Popen(
            [sys.executable, "-P", HELPER, *map(str, args)],
            env=self._env(),
            stdout=subprocess.PIPE,
            stderr=err_f,
            text=True,
        )
        proc._rotation_err_log = log_path  # type: ignore[attr-defined]
        proc._rotation_err_f = err_f  # type: ignore[attr-defined]
        self.procs.append(proc)
        return proc

    def _ready(self, proc, timeout=60):
        # 只读 READY 行；绝不在断言消息里提前 proc.stderr.read()——
        # 长驻辅助进程的 stderr 写端一直开着，read() 会永久阻塞。
        line = proc.stdout.readline().strip()
        if line != "READY":
            err = ""
            if proc.poll() is not None:
                err = self._proc_stderr(proc)[-2000:]
            raise AssertionError("辅助进程未就绪: %r rc=%s\n%s"
                                 % (line, proc.returncode, err))

    def _wait_sig(self, work, name, timeout=240):
        path = os.path.join(work, "sig", name)
        deadline = time.time() + timeout
        while not os.path.exists(path):
            if time.time() > deadline:
                diag = ["等待信号 %s 超时" % path]
                sigdir = os.path.join(work, "sig")
                try:
                    diag.append("sigdir=%s" % sorted(os.listdir(sigdir)))
                except OSError:
                    pass
                for p in self.procs:
                    rc = p.poll()
                    diag.append("proc %s rc=%s" % (p.args[-2:], rc))
                    if rc is not None:
                        log = getattr(p, "_rotation_err_log", None)
                        if log and os.path.exists(log):
                            with open(log, "rb") as f:
                                diag.append("--- stderr %s ---\n%s"
                                            % (log, f.read()[-3000:].decode(
                                                "utf-8", "replace")))
                raise AssertionError("\n".join(diag))
            time.sleep(0.02)

    def _read_sig(self, work, name):
        with open(os.path.join(work, "sig", name), "rb") as f:
            return f.read()

    def _wait_proc(self, proc, timeout=60):
        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            proc.kill()
            out, err = proc.communicate(timeout=10)
            raise AssertionError("辅助进程超时未退出: %s\nstderr=%s"
                                 % (proc.args, err[-3000:]))
        if proc.returncode != 0:
            err = self._proc_stderr(proc)
            raise AssertionError("辅助进程失败 rc=%d: %s"
                                 % (proc.returncode, err[-3000:]))

    @staticmethod
    def _proc_stderr(proc):
        """读取 _spawn 重定向到文件的辅助进程 stderr（无则返回空串）。"""
        log = getattr(proc, "_rotation_err_log", None)
        if not log or not os.path.exists(log):
            return ""
        with open(log, "rb") as f:
            return f.read().decode("utf-8", "replace")

    def _init_base(self, repo_path):
        repo = WaveRepo(repo_path)
        vid = repo.import_version(self.base_wave)
        self.assertEqual(vid, 1)
        repo.close()
        return repo_size(repo_path)

    # ------------------------------------------------------------ 断言
    def _assert_final_state(self, repo_path, base_size, reuse):
        total = repo_size(repo_path)
        growth = total - base_size
        print("\n[轮转] 仓库总大小 %d B，相对仅底稿增加 %.2f KiB（上限 64 KiB）"
              % (total, growth / 1024))
        self.assertLessEqual(growth, GROWTH_LIMIT,
                             "回收后增长 %d B 超过 64 KiB" % growth)

        fresh = WaveRepo(repo_path)
        try:
            infos = fresh.list_versions(include_deleted=True)
            state = [(v.vid, v.deleted) for v in infos]
            self.assertEqual(
                [v.vid for v in infos if not v.deleted],
                [1, EXPECTED_FINAL_VID], state,
            )
            for vid in range(2, 1 + N_ROUNDS + 1):
                self.assertTrue(
                    any(v.vid == vid and v.deleted for v in infos),
                    "临时版 v%d 仍应处于删除状态: %s" % (vid, state),
                )
                with self.assertRaises(NotFound):
                    fresh.restore(vid)

            # 底稿逐字节恢复
            self.assertEqual(fresh.restore(1), self.base_wave)

            # 新版 = 底稿中 REPLACE_POS 起 4 KiB 被已回收内容替换
            expected = bytearray(self.base_wave)
            expected[REPLACE_POS:REPLACE_POS + BLOCK_SIZE] = reuse
            got = fresh.restore(EXPECTED_FINAL_VID)
            self.assertEqual(got, bytes(expected))

            # 重开后仍能继续派生新版
            txn = fresh.derive(EXPECTED_FINAL_VID)
            marker = b"ROTATION-CONTINUE" + b"\x00" * (
                BLOCK_SIZE - len(b"ROTATION-CONTINUE"))
            cont_pos = 20 * BLOCK_SIZE
            txn.replace(cont_pos, BLOCK_SIZE, marker)
            next_vid = txn.commit()
            txn.close()
            self.assertEqual(
                fresh.read_range(next_vid, cont_pos, cont_pos + BLOCK_SIZE),
                marker,
            )
            full = bytearray(fresh.restore(next_vid))
            full[cont_pos:cont_pos + BLOCK_SIZE] = marker
            self.assertEqual(fresh.restore(next_vid), bytes(full))
            return next_vid
        finally:
            fresh.close()

    # ------------------------------------------------------------ 场景 1
    def test_two_persistent_processes_rotate_then_reuse_reclaimed_block(self):
        repo, work = self._paths("main")
        base_size = self._init_base(repo)

        reclaimer = self._spawn("reclaimer", repo, work)
        self._ready(reclaimer)
        writer = self._spawn("writer_all", repo, 1, work)
        self._ready(writer)

        self._wait_sig(work, "final_published")
        self.assertEqual(writer.stdout.readline().strip(),
                         "WRITER_FINAL %d" % EXPECTED_FINAL_VID)
        self._wait_sig(work, "round_15_gc")  # 16 轮握手均已完成

        # 原回收进程对最终新版再做一次回收
        with open(os.path.join(work, "sig", "final_go"), "wb") as f:
            f.write(b"go")
        self._wait_sig(work, "final_gc")
        print("[轮转] 最终 GC 统计:", self._read_sig(work, "final_gc").decode())

        with open(os.path.join(work, "sig", "writer_exit"), "wb") as f:
            f.write(b"x")
        with open(os.path.join(work, "sig", "reclaimer_exit"), "wb") as f:
            f.write(b"x")
        self._wait_proc(writer)
        self._wait_proc(reclaimer)
        self.assertIn("RECLAIMER_DONE", reclaimer.stdout.read())
        self.assertEqual(self._proc_stderr(reclaimer), "",
                         "reclaimer stderr: %s" % self._proc_stderr(reclaimer))
        self.assertEqual(self._proc_stderr(writer), "",
                         "writer stderr: %s" % self._proc_stderr(writer))

        reuse_path = os.path.join(work, "reuse_4k.bin")
        with open(reuse_path, "rb") as f:
            reuse = f.read()
        self.assertEqual(reuse, self.reuse)
        self._assert_final_state(repo, base_size, reuse)

    # ------------------------------------------------------------ 场景 2
    def test_writer_exit_after_commit_before_receipt_reclaimer_finishes(self):
        for crash_mode in ("no_receipt", "post_commit", "post_log"):
            with self.subTest(crash_mode=crash_mode):
                repo, work = self._paths("crash-" + crash_mode)
                base_size = self._init_base(repo)

                reclaimer = self._spawn("reclaimer", repo, work)
                self._ready(reclaimer)
                rounds = self._spawn("writer_rounds", repo, 1, work)
                self._ready(rounds)
                self._wait_sig(work, "round_15_gc")
                self._wait_proc(rounds)
                self.assertEqual(rounds.stdout.readline().strip(),
                                 "ROUNDS_DONE")

                crash = self._spawn("final_crash", repo, 1, work, crash_mode)
                try:
                    crash.communicate(timeout=60)
                except subprocess.TimeoutExpired:
                    crash.kill()
                    crash.communicate(timeout=10)
                    raise
                crash_err = self._proc_stderr(crash)
                if crash_mode == "no_receipt":
                    self.assertEqual(crash.returncode, 0, crash_err[-2000:])
                else:
                    # post_commit / post_log 注入点均以 os._exit(17) 终止
                    self.assertEqual(crash.returncode, 17, crash_err[-2000:])

                # 关键：原回收进程（同一个长驻实例）直接完成最终回收，
                # 并在 post_commit 变体中幂等补发布已 COMMIT 的批次。
                with open(os.path.join(work, "sig", "final_go"), "wb") as f:
                    f.write(b"go")
                self._wait_sig(work, "final_gc")
                print("[轮转/%s] 最终 GC 统计: %s"
                      % (crash_mode, self._read_sig(work, "final_gc").decode()))

                with open(os.path.join(work, "sig", "reclaimer_exit"), "wb") as f:
                    f.write(b"x")
                self._wait_proc(reclaimer)
                self.assertIn("RECLAIMER_DONE", reclaimer.stdout.read())
                rec_err = self._proc_stderr(reclaimer)
                self.assertEqual(rec_err, "", "reclaimer stderr: %s" % rec_err)

                with open(os.path.join(work, "reuse_4k.bin"), "rb") as f:
                    reuse = f.read()
                self._assert_final_state(repo, base_size, reuse)

    # ------------------------------------------------------------ 场景 3
    def test_reclaimer_process_itself_deletes_and_fresh_writer_publishes(self):
        repo, work = self._paths("roles")
        base_size = self._init_base(repo)

        reclaimer = self._spawn("reclaimer_delete_gc", repo, work)
        self._ready(reclaimer)
        writer = self._spawn("writer_import_only", repo, 1, work)
        self._ready(writer)
        self._wait_sig(work, "round_15_done")
        self._wait_proc(writer)
        self.assertEqual(writer.stdout.readline().strip(), "IMPORTS_DONE")

        # 16 轮回收后，由一个全新的短生命周期进程派生发布新版
        # （此时索引已被多轮压缩，验证块号水位与内容重建路径）。
        published = subprocess.run(
            [sys.executable, "-P", HELPER, "final_normal", repo, "1", work],
            env=self._env(), capture_output=True, text=True, timeout=120,
        )
        self.assertEqual(published.returncode, 0, published.stderr[-3000:])
        self.assertIn("PUBLISHED %d" % EXPECTED_FINAL_VID, published.stdout)

        with open(os.path.join(work, "sig", "final_go"), "wb") as f:
            f.write(b"go")
        self._wait_sig(work, "final_gc")
        with open(os.path.join(work, "sig", "reclaimer_exit"), "wb") as f:
            f.write(b"x")
        self._wait_proc(reclaimer)
        self.assertIn("RECLAIMER_DONE", reclaimer.stdout.read())
        rec_err = self._proc_stderr(reclaimer)
        self.assertEqual(rec_err, "", "reclaimer stderr: %s" % rec_err)

        with open(os.path.join(work, "reuse_4k.bin"), "rb") as f:
            reuse = f.read()
        self._assert_final_state(repo, base_size, reuse)


if __name__ == "__main__":
    unittest.main(verbosity=2)
