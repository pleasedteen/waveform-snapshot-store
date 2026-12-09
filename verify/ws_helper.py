"""ws_helper.py — 验证脚本的子进程模式，每个模式都是“另一个本地进程”。

仅使用标准库；wavesnap 包路径由环境变量 WAVESNAP_SRC 注入，
供调用方以 ``python3 -I`` 隔离模式运行。
"""

import hashlib
import json
import os
import random
import sys
import time

SRC = os.environ.get("WAVESNAP_SRC")
if SRC:
    sys.path.insert(0, SRC)
    from wavesnap import WaveRepo  # noqa: E402
    from wavesnap.blockstore import BLOCK_SIZE  # noqa: E402
else:
    # 作为模块被编排脚本导入时，只复用常量与数据生成函数，无需打开仓库。
    WaveRepo = None
    BLOCK_SIZE = 4096

# ---- 两批次共享的修订布局（基于同一份 16 MiB 波形） -----------------------
BIG_POS = 2 * 1024 * 1024          # 大批次：替换 8 MiB
BIG_LEN = 8 * 1024 * 1024
SMALL_POS = 12 * 1024 * 1024       # 小批次：替换 1 个 4 KiB 段
CROSS_POS = 14 * 1024 * 1024 + 3000   # 跨两个 4 KiB 段的小修订（两版相同）
CROSS_LEN = 2000


def blob_big():
    rng = random.Random(424242)
    return bytes(rng.getrandbits(8) for _ in range(BIG_LEN))


def blob_small():
    rng = random.Random(777001)
    return bytes(rng.getrandbits(8) for _ in range(BLOCK_SIZE))


def blob_cross():
    rng = random.Random(555002)
    return bytes(rng.getrandbits(8) for _ in range(CROSS_LEN))


def main():
    mode = sys.argv[1]
    repo_path = sys.argv[2]

    if mode == "big_pause":
        # 大批次：把整批正文（编辑记录）落盘后“暂停”，不提交、不持锁。
        v1 = int(sys.argv[3])
        ready_file, go_file = sys.argv[4], sys.argv[5]
        repo = WaveRepo(repo_path)
        txn = repo.derive(v1, heartbeat=True, lease_ttl=60.0)
        txn.replace(BIG_POS, BIG_LEN, blob_big())
        txn.replace(CROSS_POS, CROSS_LEN, blob_cross())
        # 与 Txn.commit() 第 1 步完全相同的落盘动作：编辑逐条 fsync。
        bdir = os.path.join(txn.tdir, "%012d" % txn._batch_seq)
        os.makedirs(bdir, exist_ok=True)
        for i, edit in enumerate(txn._pending):
            txn._write_edit(bdir, i, edit)
        # 此处没有 COMMIT、没有持 flock：暂停不应挡住任何其他进程。
        print("PAUSED tid=%d dir=%s" % (txn.tid, bdir), flush=True)
        with open(ready_file, "w") as f:
            f.write(json.dumps({"tid": txn.tid, "bdir": bdir}))
        for _ in range(1200):  # 最多等 60 秒放行信号
            if os.path.exists(go_file):
                break
            time.sleep(0.05)
        else:
            sys.exit(18)
        vid = txn.commit()
        print("BIGVID %d" % vid, flush=True)
        txn.close()
        repo.close()

    elif mode == "small_commit":
        # 小批次：独立进程派生同一底稿，提交 4 KiB 替换 + 同样的跨段小修订。
        v1 = int(sys.argv[3])
        repo = WaveRepo(repo_path)
        txn = repo.derive(v1)
        txn.replace(CROSS_POS, CROSS_LEN, blob_cross())
        txn.replace(SMALL_POS, BLOCK_SIZE, blob_small())
        vid = txn.commit()
        print("SMALLVID %d" % vid, flush=True)
        txn.close()
        repo.close()

    elif mode == "list":
        repo = WaveRepo(repo_path)
        print(" ".join(str(v.vid) for v in repo.list_versions()))
        repo.close()

    elif mode == "restore":
        vid = int(sys.argv[3])
        repo = WaveRepo(repo_path)
        data = repo.restore(vid)
        print(json.dumps({
            "vid": vid,
            "length": len(data),
            "sha256": hashlib.sha256(data).hexdigest(),
        }))
        repo.close()

    elif mode == "range":
        vid, start, end = int(sys.argv[3]), int(sys.argv[4]), int(sys.argv[5])
        repo = WaveRepo(repo_path)
        data = repo.read_range(vid, start, end)
        print(json.dumps({
            "sha256": hashlib.sha256(data).hexdigest(),
            "length": len(data),
        }))
        repo.close()

    elif mode == "crash_commit":
        # 利用库内置崩溃注入点：post_commit（COMMIT 后日志前）/
        # post_log（日志后 PUBLISHED 前），os._exit 模拟客户端收不到回执。
        v1 = int(sys.argv[3])
        point = sys.argv[4]
        os.environ["WAVESNAP_CRASH"] = point
        repo = WaveRepo(repo_path)
        txn = repo.derive(v1, lease_ttl=3600.0)
        rng = random.Random(99)
        txn.replace(0, BLOCK_SIZE,
                    bytes(rng.getrandbits(8) for _ in range(BLOCK_SIZE)))
        txn.commit()  # 预期在注入点 os._exit(17)，不会返回
        print("UNEXPECTED-COMMIT-RETURNED", flush=True)

    else:
        raise SystemExit("unknown mode: %s" % mode)


if __name__ == "__main__":
    main()
