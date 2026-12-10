"""轮转发布/回收场景的子进程辅助。

与 ``tests/_helper.py`` 一样以 ``python -P <script> <mode> ...`` 启动，
``PYTHONPATH`` / ``WAVESNAP_SRC`` 由测试注入。所有握手信号文件放在
``<work>/sig/`` 下，波形使用固定种子的伪随机字节，保证可复现。

模式：

* ``writer_all <repo> <base_vid> <work>``
      一个持续运行的写入进程：16 轮“导入 1 MiB 临时波形 + 写墓碑”，
      每轮等回收进程完成 GC 的握手；最后用第 0 轮已被回收的首个 4 KiB
      块替换底稿的一个对齐段并发布新版，随后等待退出信号。
* ``reclaimer <repo> <work>``
      一个持续运行的回收进程：按握手逐轮 ``gc()``，最后响应
      ``final_go`` 再做一次回收。
* ``writer_rounds <repo> <base_vid> <work>``
      只跑 16 轮导入+删除后退出（用于崩溃变体）。
* ``writer_import_only <repo> <base_vid> <work>``
      只导入 16 轮并通过信号文件把 vid 交给回收进程，不写墓碑。
* ``reclaimer_delete_gc <repo> <work>``
      回收进程自己读信号里的 vid、写墓碑并 ``gc()``。
* ``final_normal <repo> <base_vid> <work>``
      短生命周期进程：用已回收的 4 KiB 内容派生并提交新版，打印回执。
* ``final_crash <repo> <base_vid> <work> <no_receipt|post_commit>``
      最终提交的两种“已生效但写入进程没拿到回执就退出”：
      no_receipt 为完整提交后立即 ``os._exit(0)``；
      post_commit 利用库内注入点在 COMMIT 落盘后 ``os._exit(17)``。
"""

import os
import random
import sys
import time

# 既可能作为子进程脚本运行（测试注入 WAVESNAP_SRC），也可能被测试模块
# 直接导入以复用常量；两种情况下都要能找到仓库包根目录（本文件位于
# <SRC>/tests/_rotation_helper.py）。
_SRC = os.environ.get("WAVESNAP_SRC") or os.path.dirname(
    os.path.dirname(os.path.abspath(__file__))
)
sys.path.insert(0, _SRC)

from wavesnap import WaveRepo  # noqa: E402

BASE_SEED = 20261210
ROUND_SEED_BASE = 770000
WAVE_SIZE = 1024 * 1024
BLOCK = 4096
REPLACE_POS = 8 * BLOCK
N_ROUNDS = 16


def sig_dir(work):
    return os.path.join(work, "sig")


def sig_path(work, name):
    return os.path.join(sig_dir(work), name)


def write_sig(work, name, data=b""):
    path = sig_path(work, name)
    with open(path, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())


def read_sig(work, name):
    with open(sig_path(work, name), "rb") as f:
        return f.read()


def wait_sig(work, name, timeout=240.0):
    path = sig_path(work, name)
    deadline = time.time() + timeout
    while not os.path.exists(path):
        if time.time() > deadline:
            raise RuntimeError("辅助进程等待信号超时: %s" % path)
        time.sleep(0.01)


def round_wave(r):
    return random.Random(ROUND_SEED_BASE + r).randbytes(WAVE_SIZE)


def reuse_blob(work):
    with open(os.path.join(work, "reuse_4k.bin"), "rb") as f:
        return f.read()


def save_reuse(work, wave0):
    with open(os.path.join(work, "reuse_4k.bin"), "wb") as f:
        f.write(wave0[:BLOCK])
        f.flush()
        os.fsync(f.fileno())


def publish_reuse(repo, base_vid, work):
    """用已回收的 4 KiB 内容替换底稿对齐段，提交并返回新版本号。"""
    reuse = reuse_blob(work)
    assert len(reuse) == BLOCK
    txn = repo.derive(base_vid, lease_ttl=300.0)
    txn.replace(REPLACE_POS, BLOCK, reuse)
    return txn.commit(), txn


def mode_writer_all(repo_path, base_vid, work):
    repo = WaveRepo(repo_path)
    print("READY", flush=True)
    for r in range(N_ROUNDS):
        wave = round_wave(r)
        if r == 0:
            save_reuse(work, wave)
        vid = repo.import_version(wave)
        assert vid == base_vid + 1 + r, (vid, base_vid + 1 + r)
        repo.delete_version(vid)
        write_sig(work, "round_%02d_deleted" % r, str(vid).encode())
        wait_sig(work, "round_%02d_gc" % r)
    vid, txn = publish_reuse(repo, base_vid, work)
    write_sig(work, "final_published", str(vid).encode())
    print("WRITER_FINAL %d" % vid, flush=True)
    wait_sig(work, "writer_exit")
    txn.close()
    repo.close()


def mode_reclaimer(repo_path, work):
    repo = WaveRepo(repo_path)
    print("READY", flush=True)
    for r in range(N_ROUNDS):
        wait_sig(work, "round_%02d_deleted" % r)
        stats = repo.gc()
        write_sig(work, "round_%02d_gc" % r,
                  str(stats["blocks_removed"]).encode())
    wait_sig(work, "final_go")
    stats = repo.gc()
    write_sig(work, "final_gc", repr(stats).encode())
    print("RECLAIMER_DONE %s" % stats, flush=True)
    wait_sig(work, "reclaimer_exit")
    repo.close()


def mode_writer_rounds(repo_path, base_vid, work):
    repo = WaveRepo(repo_path)
    print("READY", flush=True)
    for r in range(N_ROUNDS):
        wave = round_wave(r)
        if r == 0:
            save_reuse(work, wave)
        vid = repo.import_version(wave)
        assert vid == base_vid + 1 + r, (vid, base_vid + 1 + r)
        repo.delete_version(vid)
        write_sig(work, "round_%02d_deleted" % r, str(vid).encode())
        wait_sig(work, "round_%02d_gc" % r)
    print("ROUNDS_DONE", flush=True)
    repo.close()


def mode_writer_import_only(repo_path, base_vid, work):
    repo = WaveRepo(repo_path)
    print("READY", flush=True)
    for r in range(N_ROUNDS):
        wave = round_wave(r)
        if r == 0:
            save_reuse(work, wave)
        vid = repo.import_version(wave)
        assert vid == base_vid + 1 + r, (vid, base_vid + 1 + r)
        write_sig(work, "round_%02d_imported" % r, str(vid).encode())
        wait_sig(work, "round_%02d_done" % r)
    print("IMPORTS_DONE", flush=True)
    repo.close()


def mode_reclaimer_delete_gc(repo_path, work):
    repo = WaveRepo(repo_path)
    print("READY", flush=True)
    for r in range(N_ROUNDS):
        wait_sig(work, "round_%02d_imported" % r)
        vid = int(read_sig(work, "round_%02d_imported" % r))
        repo.delete_version(vid)
        repo.gc()
        write_sig(work, "round_%02d_done" % r, b"ok")
    wait_sig(work, "final_go")
    stats = repo.gc()
    write_sig(work, "final_gc", repr(stats).encode())
    print("RECLAIMER_DONE %s" % stats, flush=True)
    wait_sig(work, "reclaimer_exit")
    repo.close()


def mode_final_normal(repo_path, base_vid, work):
    repo = WaveRepo(repo_path)
    vid, txn = publish_reuse(repo, base_vid, work)
    txn.close()
    repo.close()
    print("PUBLISHED %d" % vid, flush=True)


def mode_final_crash(repo_path, base_vid, work, crash_mode):
    repo = WaveRepo(repo_path)
    reuse = reuse_blob(work)
    txn = repo.derive(base_vid, lease_ttl=3600.0)
    txn.replace(REPLACE_POS, BLOCK, reuse)
    if crash_mode in ("post_commit", "post_log"):
        # 利用库内注入点：
        #  post_commit = COMMIT 落盘后、版本日志追加前 os._exit(17)；
        #  post_log    = 版本日志已追加、PUBLISHED 未写时 os._exit(17)。
        os.environ["WAVESNAP_CRASH"] = crash_mode
        txn.commit()
        raise SystemExit("%s 注入点未触发" % crash_mode)
    # no_receipt：提交已完整生效（含 PUBLISHED），进程在打印回执前退出。
    vid = txn.commit()
    os._exit(0)


def main(argv):
    mode = argv[1]
    # 统一约定：argv[2] 永远是仓库路径。
    #   回收类模式：<mode> <repo> <work>
    #   写入类模式：<mode> <repo> <base_vid> <work>
    #   崩溃模式：  <mode> <repo> <base_vid> <work> <crash_mode>
    repo_path = argv[2]
    if mode in ("reclaimer", "reclaimer_delete_gc"):
        work = argv[3]
        os.makedirs(sig_dir(work), exist_ok=True)
        if mode == "reclaimer":
            mode_reclaimer(repo_path, work)
        else:
            mode_reclaimer_delete_gc(repo_path, work)
        return

    if mode == "final_crash":
        base_vid = int(argv[3])
        work = argv[4]
        crash_mode = argv[5]
        os.makedirs(sig_dir(work), exist_ok=True)
        mode_final_crash(repo_path, base_vid, work, crash_mode)
        return

    base_vid = int(argv[3])
    work = argv[4]
    os.makedirs(sig_dir(work), exist_ok=True)
    if mode == "writer_all":
        mode_writer_all(repo_path, base_vid, work)
    elif mode == "writer_rounds":
        mode_writer_rounds(repo_path, base_vid, work)
    elif mode == "writer_import_only":
        mode_writer_import_only(repo_path, base_vid, work)
    elif mode == "final_normal":
        mode_final_normal(repo_path, base_vid, work)
    else:
        raise SystemExit("unknown rotation helper mode: %s" % mode)


if __name__ == "__main__":
    main(sys.argv)
