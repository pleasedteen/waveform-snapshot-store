"""wavesnap 命令行入口。

用法示例见项目 README，常用命令：

    python -m wavesnap --repo ./repo import wave.bin
    python -m wavesnap --repo ./repo list
    python -m wavesnap --repo ./repo derive 1
    python -m wavesnap --repo ./repo edit 3 insert 4096 --file ins.bin
    python -m wavesnap --repo ./repo commit 3
    python -m wavesnap --repo ./repo verify 2
    python -m wavesnap --repo ./repo restore 2 --start 0 --end 4096
    python -m wavesnap --repo ./repo trim 2
    python -m wavesnap --repo ./repo delete 2
    python -m wavesnap --repo ./repo gc
"""

import argparse
import json
import os
import sys

from .errors import CorruptionError, NotFound, WavesnapError
from .repo import WaveRepo, repo_size


def _read_edit_data(args):
    if args.file:
        with open(args.file, "rb") as f:
            return f.read()
    if args.text is not None:
        return args.text.encode("utf-8")
    if args.hex is not None:
        return bytes.fromhex(args.hex)
    raise SystemExit("edit 的 insert/replace 需要 --file/--text/--hex 之一提供数据")


def build_parser():
    p = argparse.ArgumentParser(
        prog="wavesnap", description="本地二进制波形快照库"
    )
    p.add_argument("--repo", required=True, help="仓库目录路径")
    p.add_argument("--no-fsync", action="store_true",
                   help="关闭 fsync（仅用于压测，不保证崩溃安全）")
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("init", help="初始化空仓库")
    sub.add_parser("list", help="列出已发布版本")

    sp = sub.add_parser("import", help="导入文件作为初版")
    sp.add_argument("file")

    sp = sub.add_parser("derive", help="从现存版本派生事务")
    sp.add_argument("base_vid", type=int)
    sp.add_argument("--heartbeat", action="store_true",
                    help="启动后台租约续期（长事务）")

    sp = sub.add_parser("open", help="重新打开已有事务")
    sp.add_argument("tid", type=int)
    sp.add_argument("--heartbeat", action="store_true")

    sp = sub.add_parser("edit", help="向事务追加一段修订")
    sp.add_argument("tid", type=int)
    sp.add_argument("kind", choices=["insert", "delete", "replace"])
    sp.add_argument("pos", type=int)
    sp.add_argument("length", nargs="?", type=int, default=0,
                    help="delete/replace 的目标长度")
    sp.add_argument("--file")
    sp.add_argument("--text")
    sp.add_argument("--hex")

    sp = sub.add_parser("commit", help="发布事务当前批次修订")
    sp.add_argument("tid", type=int)

    sp = sub.add_parser("abort-batch", help="丢弃事务当前批次修订")
    sp.add_argument("tid", type=int)

    sp = sub.add_parser("abort", help="中止事务并删除其目录")
    sp.add_argument("tid", type=int)

    sp = sub.add_parser("close", help="优雅关闭事务（已发布版本保留，"
                                      "事务目录可被 gc 回收）")
    sp.add_argument("tid", type=int)

    sp = sub.add_parser("verify", help="校验版本，报告不可读字节区间")
    sp.add_argument("vid", type=int)

    sp = sub.add_parser("restore", help="恢复完整版本或指定区间")
    sp.add_argument("vid", type=int)
    sp.add_argument("--start", type=int)
    sp.add_argument("--end", type=int)
    sp.add_argument("--out", help="输出文件，缺省写到标准输出")

    sp = sub.add_parser("trim", help="剪除坏区间并发布新版本")
    sp.add_argument("vid", type=int)

    sp = sub.add_parser("delete", help="删除版本（写墓碑）")
    sp.add_argument("vid", type=int)

    sub.add_parser("gc", help="回收无主空间")
    sub.add_parser("du", help="统计仓库文件总字节数")

    sp = sub.add_parser("backup-list", help="列出备份流中的完整时点")
    sp.add_argument("--json", action="store_true")

    sp = sub.add_parser("backup-full", help="确保只读全备已建立")
    sp.add_argument("--root", help="备份根目录（缺省为 <repo>.backup）")

    sp = sub.add_parser("backup-restore", help="只凭全备与增量流还原到指定时点")
    sp.add_argument("dest", help="恢复目标目录（必须不存在或为空）")
    sp.add_argument("--upto", type=int, default=None,
                    help="操作序号；缺省恢复到最后一个完整时点")
    sp.add_argument("--root", help="备份根目录（缺省为 <repo>.backup）")
    return p


def main(argv=None):
    args = build_parser().parse_args(argv)
    backup_root = getattr(args, "root", None)
    repo = WaveRepo(args.repo, durable=not args.no_fsync,
                    backup_root=backup_root)
    try:
        return _dispatch(repo, args)
    except NotFound as e:
        print("not-found: %s" % e, file=sys.stderr)
        return 2
    except CorruptionError as e:
        print("corrupt: %s" % e, file=sys.stderr)
        print(json.dumps({"bad_ranges": e.bad_ranges}))
        return 3
    except WavesnapError as e:
        print("error: %s" % e, file=sys.stderr)
        return 1


def _dispatch(repo, args):
    cmd = args.cmd
    if cmd == "init":
        print("initialized: %s" % repo.root)
        return 0

    if cmd == "list":
        for info in repo.list_versions(include_deleted=True):
            flag = " trimmed" if info.is_trimmed else ""
            dead = " deleted" if info.deleted else ""
            print("v%d\t%d bytes\tparent=%s%s%s"
                  % (info.vid, info.length,
                     info.parent if info.parent else "-", flag, dead))
        return 0

    if cmd == "import":
        with open(args.file, "rb") as f:
            data = f.read()
        vid = repo.import_version(data)
        print("published v%d (%d bytes)" % (vid, len(data)))
        return 0

    if cmd == "derive":
        txn = repo.derive(args.base_vid, heartbeat=args.heartbeat)
        print("txn %d opened (base v%d)" % (txn.tid, txn.base_vid))
        return 0

    if cmd == "open":
        txn = repo.open_txn(args.tid, heartbeat=args.heartbeat)
        print("txn %d opened (base v%d)" % (txn.tid, txn.base_vid))
        return 0

    if cmd == "edit":
        txn = repo.open_txn(args.tid)
        if args.kind == "insert":
            txn.insert(args.pos, _read_edit_data(args))
        elif args.kind == "delete":
            txn.delete(args.pos, args.length)
        else:
            txn.replace(args.pos, args.length, _read_edit_data(args))
        print("txn %d: %s staged (pending=%d)"
              % (txn.tid, args.kind, txn.pending_count))
        return 0

    if cmd == "commit":
        txn = repo.open_txn(args.tid)
        vid = txn.commit()
        print("published v%d from txn %d" % (vid, txn.tid))
        return 0

    if cmd == "abort-batch":
        txn = repo.open_txn(args.tid)
        txn.abort_batch()
        print("txn %d: pending edits discarded" % txn.tid)
        return 0

    if cmd == "abort":
        txn = repo.open_txn(args.tid)
        txn.abort()
        print("txn %d aborted" % args.tid)
        return 0

    if cmd == "close":
        txn = repo.open_txn(args.tid)
        txn.close()
        print("txn %d closed" % args.tid)
        return 0

    if cmd == "verify":
        bad = repo.verify(args.vid)
        print(json.dumps({"vid": args.vid, "bad_ranges": bad}))
        return 0 if not bad else 4

    if cmd == "restore":
        if args.start is None and args.end is None:
            data = repo.restore(args.vid)
        else:
            start = args.start or 0
            end = args.end if args.end is not None else \
                repo.get_manifest(args.vid).length
            data = repo.read_range(args.vid, start, end)
        if args.out:
            with open(args.out, "wb") as f:
                f.write(data)
            print("restored %d bytes -> %s" % (len(data), args.out))
        else:
            sys.stdout.buffer.write(data)
            sys.stdout.buffer.flush()
        return 0

    if cmd == "trim":
        new_vid = repo.trim(args.vid)
        print("trimmed v%d -> published v%d" % (args.vid, new_vid))
        return 0

    if cmd == "delete":
        repo.delete_version(args.vid)
        print("v%d tombstoned" % args.vid)
        return 0

    if cmd == "gc":
        stats = repo.gc()
        print(json.dumps(stats, ensure_ascii=False))
        return 0

    if cmd == "du":
        print(repo_size(args.repo))
        return 0

    if cmd == "backup-list":
        points = repo.backup_points()
        if args.json:
            print(json.dumps([
                {"seq": p.seq, "op": p.op, "vid": p.vid,
                 "parent": p.parent, "length": p.length}
                for p in points
            ]))
        else:
            for p in points:
                print("%d\t%s\tv%d\tparent=%s\t%d bytes"
                      % (p.seq, p.op, p.vid,
                         p.parent if p.parent else "-", p.length))
        return 0

    if cmd == "backup-full":
        path = repo.backup_ensure_full()
        print("full snapshot: %s" % path)
        return 0

    if cmd == "backup-restore":
        point = repo.backup_restore(args.dest, upto=args.upto)
        print(json.dumps({
            "seq": point.seq, "op": point.op, "vid": point.vid,
            "parent": point.parent, "length": point.length,
            "path": point.path,
        }))
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
