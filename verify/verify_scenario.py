#!/usr/bin/env python3
"""端到端验证题目四项要求，预算 80 秒，全程本地、无第三方依赖。

用一条命令运行（隔离模式，避免同名模块污染）：

    python3 -I /workspace/verify/verify_scenario.py

场景基于 tests/fixtures.py 的固定种子 16 MiB 波形（种子 20261128）：
两批次分别替换 8 MiB 和 4 KiB，另含一个跨两个 4 KiB 段、两版完全相同的
小修订。全部断言失败即非零退出并打印原因。
"""

import hashlib
import json
import os
import random
import shutil
import subprocess
import sys
import tempfile
import time

WAVESNAP_ROOT = "/workspace/wavesnap"
sys.path.insert(0, WAVESNAP_ROOT)
VERIFY_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, VERIFY_DIR)

from wavesnap import WaveRepo, repo_size  # noqa: E402
from wavesnap.blockstore import INDEX_MAGIC, INDEX_REC_SIZE  # noqa: E402
from wavesnap.repo import LEASE_REC  # noqa: E402

sys.path.insert(0, os.path.join(WAVESNAP_ROOT, "tests"))
import fixtures  # noqa: E402

HELPER = os.path.join(VERIFY_DIR, "ws_helper.py")
BLOCK = 4096

from ws_helper import (  # noqa: E402
    BIG_POS, BIG_LEN, SMALL_POS, CROSS_POS, CROSS_LEN,
    blob_big, blob_small, blob_cross,
)

PASS, FAIL = "PASS", "FAIL"
results = []


def check(name, cond, detail=""):
    tag = PASS if cond else FAIL
    results.append((name, cond, detail))
    print("[%s] %s%s" % (tag, name, (" — " + detail) if detail else ""))
    if not cond:
        raise AssertionError(name + (": " + detail if detail else ""))


def run(mode, repo, *args, timeout=60):
    env = dict(os.environ, WAVESNAP_SRC=WAVESNAP_ROOT)
    cmd = [sys.executable, "-I", HELPER, mode, repo, *map(str, args)]
    p = subprocess.run(cmd, env=env, capture_output=True, text=True,
                       timeout=timeout)
    if p.returncode != 0:
        raise AssertionError("helper %s 失败 rc=%d: %s"
                             % (mode, p.returncode, p.stderr.strip()))
    return p.stdout.strip()


def start(mode, repo, *args):
    env = dict(os.environ, WAVESNAP_SRC=WAVESNAP_ROOT)
    cmd = [sys.executable, "-I", HELPER, mode, repo, *map(str, args)]
    return subprocess.Popen(cmd, env=env, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, text=True)


def wait_file(path, timeout=30):
    deadline = time.time() + timeout
    while not os.path.exists(path):
        if time.time() > deadline:
            raise AssertionError("等待信号文件超时: %s" % path)
        time.sleep(0.02)


def expire_lease(repo_path):
    """把存活事务的租约写成已过期，模拟租约超时后再 GC。"""
    tdir = os.path.join(repo_path, "txn")
    for name in os.listdir(tdir):
        with open(os.path.join(tdir, name, "lease"), "wb") as f:
            f.write(LEASE_REC.pack(0.0))
            f.flush()
            os.fsync(f.fileno())


def expected_big(wave):
    w = bytearray(wave)
    w[BIG_POS:BIG_POS + BIG_LEN] = blob_big()
    w[CROSS_POS:CROSS_POS + CROSS_LEN] = blob_cross()
    return bytes(w)


def expected_small(wave):
    w = bytearray(wave)
    w[CROSS_POS:CROSS_POS + CROSS_LEN] = blob_cross()
    w[SMALL_POS:SMALL_POS + BLOCK] = blob_small()
    return bytes(w)


def main():
    t_start = time.time()
    tmp = tempfile.mkdtemp(prefix="ws-verify-")
    try:
        wave = fixtures.make_wave()
        check("夹具：固定种子 16 MiB 波形", len(wave) == 16 * 1024 * 1024)

        # ============================================================
        # 仓库 A：暂停 / 并发小批次 / 删底稿回收 / 去重 / 强杀（需求1、2）
        # ============================================================
        repo_a = os.path.join(tmp, "repoA")
        r = WaveRepo(repo_a)
        v1 = r.import_version(wave)
        # 再建一个与 v1 并存的版本，作为“无关正文”供另一进程回收
        extra = bytes(random.Random(31337).getrandbits(8)
                      for _ in range(BLOCK * 8))
        t0 = r.derive(v1)
        t0.replace(0, BLOCK, extra[:BLOCK])
        v_other = t0.commit()
        t0.close()
        r.close()
        check("仓库A：v1 与无关版本 v%d 就绪" % v_other, v_other == 2)

        ready = os.path.join(tmp, "ready.json")
        go = os.path.join(tmp, "GO")
        # 大批次进程：正文落盘后暂停（不提交、不持锁、带心跳）
        big = start("big_pause", repo_a, v1, ready, go)
        wait_file(ready)
        info = json.loads(open(ready).read())
        bdir = info["bdir"]
        check("大批次：正文(编辑记录)已落盘并暂停，且无 COMMIT 标记",
              os.path.isdir(bdir)
              and not os.path.exists(os.path.join(bdir, "COMMIT"))
              and not os.path.exists(os.path.join(bdir, "PUBLISHED")))

        # --- 暂停期间：小批次在另一进程提交，不被挡住 -------------------
        out = run("small_commit", repo_a, v1, timeout=60)
        v_small = int(out.split()[1])
        check("需求1：暂停不挡小批次，另一进程已提交 v%d" % v_small,
              v_small >= 3)

        # --- 暂停期间：新进程能打开仓库（恢复/列出版本），不被挡住 ------
        listed = run("list", repo_a)
        check("需求1：暂停不挡新进程重开，可见版本 %s" % listed,
              "1" in listed.split() and str(v_small) in listed.split())
        rr = run("range", repo_a, v1, BIG_POS, BIG_POS + BLOCK)
        rj = json.loads(rr)
        check("需求1：新进程从底稿恢复区间内容正确",
              rj["length"] == BLOCK
              and rj["sha256"] ==
              hashlib.sha256(wave[BIG_POS:BIG_POS + BLOCK]).hexdigest())

        # --- 暂停期间：另一进程删除底稿并 gc，事务仍引用的内容须保留 -----
        r = WaveRepo(repo_a)
        size_before_gc = repo_size(repo_a)
        r.delete_version(v1)
        stats1 = r.gc()
        r.close()
        check("需求1：删底稿+回收不挡且不破坏暂停事务"
              "（事务根保留其块，blocks_removed=%d）"
              % stats1["blocks_removed"],
              stats1["blocks_removed"] == 0)
        # 无关版本 v_other 随后也删掉并回收：这部分“无关正文”应被真正回收
        r = WaveRepo(repo_a)
        r.delete_version(v_other)
        stats_other = r.gc()
        r.close()
        check("需求1：另一进程可回收无关正文（v%d 独占块被回收，%d 块）"
              % (v_other, stats_other["blocks_removed"]),
              stats_other["blocks_removed"] > 0)

        # --- 放行大批次：仍能继续并发布；两版均可完整还原 ---------------
        with open(go, "w") as f:
            f.write("go")
        stdout, stderr = big.communicate(timeout=60)
        check("大批次放行后正常退出(rc=0)", big.returncode == 0,
              stderr.strip())
        v_big = int([l for l in stdout.splitlines()
                     if l.startswith("BIGVID")][0].split()[1])
        check("大批次已发布 v%d" % v_big, v_big > v_small)

        want_big, want_small = expected_big(wave), expected_small(wave)
        rb = json.loads(run("restore", repo_a, v_big))
        rs = json.loads(run("restore", repo_a, v_small))
        check("需求2：大版 v%d 可完整还原（%d 字节，哈希一致）"
              % (v_big, rb["length"]),
              rb["length"] == len(want_big)
              and rb["sha256"] == hashlib.sha256(want_big).hexdigest())
        check("需求2：小版 v%d 可完整还原（%d 字节，哈希一致）"
              % (v_small, rs["length"]),
              rs["length"] == len(want_small)
              and rs["sha256"] == hashlib.sha256(want_small).hexdigest())

        # --- 跨两个 4 KiB 段的相同修订：去重，每段磁盘只存一份 ----------
        rr2 = WaveRepo(repo_a)
        mb = rr2.get_manifest(v_big)
        ms = rr2.get_manifest(v_small)
        seg_a, seg_b = (CROSS_POS // BLOCK) * BLOCK, \
                       ((CROSS_POS + CROSS_LEN - 1) // BLOCK) * BLOCK
        want_digests = []
        for seg_start in (seg_a, seg_b):
            bid_b = mb.entries[seg_start // BLOCK][0]
            bid_s = ms.entries[seg_start // BLOCK][0]
            dg_b = rr2.store.block_digest(bid_b).hex()
            dg_s = rr2.store.block_digest(bid_s).hex()
            check("需求2：跨段修订段@%d 在两版中引用同一块" % seg_start,
                  dg_b == dg_s)
            want_digests.append(dg_b)
        # 每个去重块在 blocks/ 下物理上恰好一个文件
        paths = [rr2.store.object_path(bytes.fromhex(d)) for d in want_digests]
        check("需求2：两个完整段各只在磁盘存一份（%d 个物理块文件）"
              % len(paths),
              all(os.path.exists(p) for p in paths) and len(set(paths)) == 2)
        rr2.close()

        # --- 删除小版并回收：小版独占块被回收，大版与共享块完好 ---------
        r = WaveRepo(repo_a)
        files_before = len(r.store.all_block_files())
        size_before = repo_size(repo_a)
        r.delete_version(v_small)
        st = r.gc()
        check("需求2：回收小版独占块（blocks_removed=%d > 0）"
              % st["blocks_removed"], st["blocks_removed"] > 0)
        check("需求2：回收后大版仍完好", r.verify(v_big) == [])
        check("需求2：共享跨段块仍在磁盘上",
              all(os.path.exists(p) for p in paths))
        # 块索引只追加、不压缩；回收效果以物理块文件数与仓库体积衡量
        files_after = len(r.store.all_block_files())
        check("需求2：物理块文件确实减少（%d -> %d，仓库 %d -> %d 字节）"
              % (files_before, files_after, size_before,
                 repo_size(repo_a)),
              files_after < files_before
              and repo_size(repo_a) < size_before)
        r.close()

        # ============================================================
        # 仓库 B：暂停处强杀 —— 大批次不可见，遗留空间可回收（需求3）
        # ============================================================
        repo_b = os.path.join(tmp, "repoB")
        rb = WaveRepo(repo_b)
        bv1 = rb.import_version(wave)
        rb.close()
        ready_b = os.path.join(tmp, "readyB.json")
        go_b = os.path.join(tmp, "GOB")  # 永不创建
        victim = start("big_pause", repo_b, bv1, ready_b, go_b)
        wait_file(ready_b)
        info_b = json.loads(open(ready_b).read())
        victim.kill()
        victim.wait()
        check("需求3：暂停处被 SIGKILL 强杀(rc=%s)" % victim.returncode,
              victim.returncode != 0)

        fresh = WaveRepo(repo_b)
        check("需求3：强杀后大批次完全不可见，只剩底稿 v1",
              [v.vid for v in fresh.list_versions()] == [bv1])
        check("需求3：底稿仍可完整还原",
              fresh.restore(bv1) == wave)
        size_kill = repo_size(repo_b)
        expire_lease(repo_b)
        stb = fresh.gc()
        check("需求3：遗留无主事务空间可回收（txns_reaped=%d）"
              % stb["txns_reaped"], stb["txns_reaped"] == 1)
        check("需求3：GC 后事务目录已删除",
              not os.path.exists(os.path.join(repo_b, "txn",
                                              "%012d" % info_b["tid"])))
        check("需求3：GC 后仓库体积下降（%d -> %d 字节）"
              % (size_kill, repo_size(repo_b)),
              repo_size(repo_b) < size_kill)
        fresh.close()

        # ============================================================
        # 仓库 C：提交落盘但回执丢失 —— 连续重开得到同一完整版本（需求4）
        # ============================================================
        repo_c = os.path.join(tmp, "repoC")
        small_wave = bytes(random.Random(2026).getrandbits(8)
                           for _ in range(BLOCK * 64))  # 256 KiB，加快速度
        rc = WaveRepo(repo_c)
        cv1 = rc.import_version(small_wave)
        rc.close()

        # 注入点 B：COMMIT 已落盘，版本日志一条都没写
        p = run_crash("crash_commit", repo_c, cv1, "post_commit")
        check("需求4：COMMIT 后、发布登记前强杀(rc=17)", p.returncode == 17)
        f1 = WaveRepo(repo_c)
        check("需求4：重开#1 幂等补发布，得到 v2",
              [v.vid for v in f1.list_versions()] == [cv1, cv1 + 1])
        want2 = blob_for_crash(small_wave)
        check("需求4：重开#1 的 v2 即完整修订版本",
              f1.restore(cv1 + 1) == want2)
        f1.close()
        f2 = WaveRepo(repo_c)
        check("需求4：连续重开#2 得到同一版本（无重复发布）",
              [v.vid for v in f2.list_versions()] == [cv1, cv1 + 1]
              and f2.restore(cv1 + 1) == want2)
        f2.close()

        # 注入点 C：发布登记（版本日志）只写了一部分就被杀
        repo_c2 = os.path.join(tmp, "repoC2")
        r2 = WaveRepo(repo_c2)
        c2v1 = r2.import_version(small_wave)
        r2.close()
        p2 = run_crash("crash_commit", repo_c2, c2v1, "post_log")
        check("需求4：发布登记写入后、PUBLISHED 前强杀(rc=17)",
              p2.returncode == 17)
        # 字面模拟“发布登记只写了一部分”：截掉日志尾部 10 字节，
        # 使最后一条 49 字节记录不完整（重放时应被忽略，改由 COMMIT 补发布）
        log_path = os.path.join(repo_c2, "versions.log")
        size = os.path.getsize(log_path)
        with open(log_path, "r+b") as f:
            f.truncate(size - 10)
        check("需求4：已把发布登记截断为不完整记录（%d -> %d 字节）"
              % (size, size - 10), True)
        g1 = WaveRepo(repo_c2)
        check("需求4：部分登记后重开#1 得到同一完整 v2",
              [v.vid for v in g1.list_versions()] == [c2v1, c2v1 + 1]
              and g1.restore(c2v1 + 1) == blob_for_crash(small_wave))
        g1.close()
        g2 = WaveRepo(repo_c2)
        check("需求4：部分登记后重开#2 仍是同一完整 v2",
              [v.vid for v in g2.list_versions()] == [c2v1, c2v1 + 1]
              and g2.restore(c2v1 + 1) == blob_for_crash(small_wave))
        g2.close()

        # 同类加固：块索引写入中途崩溃会留下不完整尾记录。按提交模型，该记录
        # 对应的块不可能属于任何已发布版本（索引在 COMMIT 之前写），它是待回收
        # 垃圾；要保证的是：现存版本完好、后续写入重新对齐、孤儿块可被 GC 回收。
        repo_d = os.path.join(tmp, "repoD")
        rd = WaveRepo(repo_d)
        dv1 = rd.import_version(small_wave)
        rd.close()
        idx = os.path.join(repo_d, "index.log")
        # 直接伪造一条 15 字节的撕裂索引尾记录（不属于任何清单/版本）
        with open(idx, "ab") as f:
            f.write(b"\x00" * 15)
        # 再放一个未入索引的孤儿块文件，模拟“块已落盘、索引未写完”
        orphan_digest = hashlib.sha256(b"torn-index-orphan").digest().hex()
        orphan_path = os.path.join(repo_d, "blocks", orphan_digest[:2],
                                   orphan_digest)
        os.makedirs(os.path.dirname(orphan_path), exist_ok=True)
        with open(orphan_path, "wb") as f:
            f.write(b"torn-index-orphan")
        h1 = WaveRepo(repo_d)
        check("需求4：块索引残留撕裂尾记录，现存版本重开仍完整可恢复",
              [v.vid for v in h1.list_versions()] == [dv1]
              and h1.restore(dv1) == small_wave)
        tx2 = h1.derive(dv1)
        tx2.replace(0, BLOCK, b"E" * BLOCK)
        dv2 = tx2.commit()
        tx2.close()
        h1.close()
        idx_after = os.path.getsize(idx)
        check("需求4：带撕裂尾索引再写入后，索引回到记录整数边界",
              (idx_after - len(INDEX_MAGIC)) % INDEX_REC_SIZE == 0)
        h2 = WaveRepo(repo_d)
        check("需求4：索引自愈后新版本可完整恢复、旧版本无丢失",
              [v.vid for v in h2.list_versions()] == [dv1, dv2]
              and h2.restore(dv2) == b"E" * BLOCK + small_wave[BLOCK:])
        st_d = h2.gc()
        check("需求4：撕裂写入遗留的孤儿块可被 GC 回收（orphan=%d）"
              % st_d["orphan_files_removed"],
              st_d["orphan_files_removed"] >= 1
              and not os.path.exists(orphan_path))
        check("需求4：GC 后两个版本仍完好",
              h2.verify(dv1) == [] and h2.verify(dv2) == [])
        h2.close()

        elapsed = time.time() - t_start
        print("\n==== 汇总 ====")
        for name, ok, _d in results:
            print("  %s  %s" % (PASS if ok else FAIL, name))
        print("全部 %d 项断言通过，总耗时 %.1f 秒（预算 80 秒）"
              % (len(results), elapsed))
        check("时间预算 80 秒", elapsed <= 80, "%.1fs" % elapsed)
        return 0
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def run_crash(mode, repo, vid, point):
    env = dict(os.environ, WAVESNAP_SRC=WAVESNAP_ROOT)
    cmd = [sys.executable, "-I", HELPER, mode, repo, str(vid), point]
    return subprocess.run(cmd, env=env, capture_output=True, text=True,
                          timeout=60)


def blob_for_crash(small_wave):
    rng = random.Random(99)
    w = bytearray(small_wave)
    w[0:BLOCK] = bytes(rng.getrandbits(8) for _ in range(BLOCK))
    return bytes(w)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except AssertionError as exc:
        print("\n验证失败: %s" % exc, file=sys.stderr)
        sys.exit(1)
