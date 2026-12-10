"""测试辅助：以子进程方式运行仓库操作，用于模拟“另一个本地进程”和强制终止。

约定：``python -P <script> <repo> <args...>``，PYTHONPATH 由调用方注入。
"""

import os
import sys

sys.path.insert(0, os.environ["WAVESNAP_SRC"])

from wavesnap import WaveRepo  # noqa: E402


def main():
    mode = sys.argv[1]
    repo_path = sys.argv[2]
    repo = WaveRepo(repo_path)

    if mode == "derive":
        # 派生后不退出：持有事务等待，直到外部删除底稿并回收。
        base_vid = int(sys.argv[3])
        txn = repo.derive(base_vid, heartbeat=True, lease_ttl=60.0)
        txn.renew()
        print("TXN %d" % txn.tid, flush=True)
        # 等待外部写入的 go 信号文件，再提交修订
        go = os.path.join(repo_path, "GO")
        while not os.path.exists(go):
            txn.renew()
        blob = b"concurrent-process-insert"  # 27 字节头 + 补零到整 4 KiB
        txn.insert(0, blob + b"\x00" * (4096 - len(blob)))
        vid = txn.commit()
        print("PUBLISHED %d" % vid, flush=True)
        txn.close()

    elif mode == "crash_uncommitted":
        # 派生、加修订但永不提交，随后由父进程 SIGKILL。
        base_vid = int(sys.argv[3])
        txn = repo.derive(base_vid, lease_ttl=3600.0)
        txn.insert(0, b"x" * 4096)
        txn.replace(8192, 4096, b"y" * 4096)
        print("TXN %d" % txn.tid, flush=True)
        # 挂起等待被杀
        while True:
            import time
            time.sleep(60)

    elif mode == "crash_post_commit":
        # 利用提交过程中的崩溃注入点：COMMIT 已落盘、日志未追加时 _exit。
        base_vid = int(sys.argv[3])
        point = sys.argv[4] if len(sys.argv) > 4 else "post_commit"
        os.environ["WAVESNAP_CRASH"] = point
        txn = repo.derive(base_vid, lease_ttl=3600.0)
        txn.insert(0, b"z" * 4096)
        try:
            txn.commit()
        except SystemExit:
            raise
        print("UNEXPECTED-COMMIT-OK", flush=True)

    elif mode == "crash_rolling_final":
        # 八波轮换后的最后一批：把固定种子的最早 2 MiB 波形作为 v9 换回来，
        # 在 PUBLISHED 之后、Txn.commit 返回版本号之前由注入点强制退出。
        import random

        base_vid = int(sys.argv[3])
        seed = int(sys.argv[4]) if len(sys.argv) > 4 else 20261210
        wave = random.Random(seed).randbytes(2 * 1024 * 1024)
        os.environ["WAVESNAP_CRASH"] = "post_published"
        old_len = repo.get_manifest(base_vid).length
        txn = repo.derive(base_vid, lease_ttl=3600.0)
        # 轮换语义：最后一批发布前先给底稿写墓碑；派生事务仍持有底稿引用，
        # 因此崩溃后的第一次 GC 不会误删它，租约过期并回收事务目录后才释放。
        repo.delete_version(base_vid)
        txn.replace(0, old_len, wave)
        txn.commit()
        print("UNEXPECTED-ROLLING-COMMIT-OK", flush=True)

    elif mode == "range_read":
        # 新进程恢复指定区间，打印读入字节数与内容 sha256，供资源断言。
        import hashlib
        import json
        vid = int(sys.argv[3])
        start = int(sys.argv[4])
        end = int(sys.argv[5])
        repo.reset_read_counter()
        data = repo.read_range(vid, start, end)
        print(json.dumps({
            "bytes_read": repo.bytes_read,
            "sha256": hashlib.sha256(data).hexdigest(),
            "length": len(data),
        }))

    elif mode == "reopen_list":
        # 新进程打开仓库并列出全部版本。
        print(" ".join(str(v.vid) for v in repo.list_versions()))

    elif mode == "reopen_commit":
        # 新进程重开既有事务，追加一个批次并提交。
        tid = int(sys.argv[3])
        blob = bytes([int(sys.argv[4])]) * 4096
        txn = repo.open_txn(tid)
        txn.replace(0, 4096, blob)
        vid = txn.commit()
        print("PUBLISHED %d base=%d" % (vid, txn.base_vid))
        txn.close()

    else:
        raise SystemExit("unknown mode: %s" % mode)


if __name__ == "__main__":
    main()
