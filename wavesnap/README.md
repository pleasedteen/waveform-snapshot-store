# wavesnap — 本地二进制波形快照库

纯 Python、零第三方依赖的嵌入式快照库，用于对大块二进制波形做版本化管理。
全部数据保存在一个本地仓库目录中，无服务进程、无网络、无外部存储。

## 能力概览

- **导入初版**：把一段完整波形作为第一个版本发布。
- **列出已发布版本**：版本号、逻辑长度、父版本、是否为剪除版本。
- **从任意现存版本派生**：派生得到一个长事务，可逐段接收修订：
  - `insert(pos, data)`：在字节位置 `pos` 前插入；
  - `delete(pos, length)`：删除 `[pos, pos+length)`；
  - `replace(pos, length, data)`：等长或不等长替换。
  - 修订按顺序作用在不断变化的逻辑流上，`commit()` 把整批修订原子发布
    为一个新版本；同一事务可以连续提交多批。
- **删除与回收**：`delete_version` 写墓碑，`gc` 回收不再被任何现存版本或
  存活事务引用的块、清单和崩溃遗留空间。
- **校验与恢复**：
  - `verify` 报告版本中全部不可读字节区间（半开区间，已合并）；
  - 完整恢复 `restore` 必须通过校验，否则抛 `CorruptionError`；
  - 区间恢复 `read_range` 同样必须通过校验；坏片段两侧的完好区间可单独
    恢复；
  - `trim` 从受损版本剪除全部不可读区间，发布一个可完整恢复的新版本，
    原受损版本仍保留并继续报告损坏。
- **崩溃安全**：每批修订先落编辑日志、再写 `COMMIT` 标记、最后追加版本
  日志与 `PUBLISHED` 标记。强制终止后重开，每批修订要么完整可见、要么
  完全不可见；遗留的无主事务空间可由 `gc` 释放。
- **并发安全**：写操作通过 `flock` 进程间排他锁串行化；事务带租约
  （可心跳续租）。派生等待期间，另一个进程删除底稿并回收时，事务仍引用
  的内容会被保留，事务随后仍能继续并发布。
- **连续备份**：首次发布/删除时自动在仓库旁建立一份**只读全备**
  （`<repo>.backup/full/`，文件置为只读，永不改写），此后每次发布
  （`import`/`commit`/`trim`）或删除成功，都会把对应变更追加到本地备份流
  （`stream.log`）。只凭全备 + 这条流即可还原任意完整时点的版本号、父版本
  与波形内容；末次变更只收到一部分（尾部残帧）时，默认恢复到上一个完整
  时点。

## 一条命令跑测试

```bash
./run_tests.sh
```

固定种子夹具（`tests/fixtures.py`，标准库 MT19937，种子 `20261128`）构造
16 MiB 伪随机波形，在开头插入 4 KiB，再在 32 个不同位置各做一次 4 KiB
等长替换，每步保留一版。测试断言：

- 仓库文件总长度相对 16 MiB 初版增长 **不超过 2 MiB**（实测约 1.48 MiB）；
- 从全新进程恢复任一版本的任意 4 KiB 区间，实际读入的仓库正文（含校验与
  解码所读）**不超过 256 KiB**（实测约 36 KiB；即使把打开仓库时读取索引
  和版本日志的字节也算入，也仅约 203 KiB）；
- 全套 34 个测试在约 15 秒内完成，预算 80 秒。测试覆盖三个崩溃注入点
  （编辑落盘后、COMMIT 后、版本日志追加后）的原子性与幂等恢复，以及连续
  备份的逐时点还原、残帧回退、只读全备、跨进程分支与 1 MiB 备份预算。

## 仓库布局

```
<repo>/
├── blocks/aa/<64位sha256>     不可变 4 KiB 块对象，按哈希前两分片
├── index.log                  追加式块索引：id -> (sha256, 长度)
├── manifests/<sha256>         不可变版本清单（块 id + 段长度数组）
├── versions.log               追加式版本日志（版本记录与墓碑）
├── txn/<tid>/                 派生事务：编辑日志、COMMIT/PUBLISHED、租约
├── lock                       flock 进程间互斥锁
└── meta.json                  版本号/事务号分配水位

<repo>.backup/                 连续备份（与仓库同级，仓库被回收后仍可恢复）
├── full/                      只读全备（创建后文件全部置为 0o444）
│   ├── FULL.json              全备元数据（格式、创建时间、基准序号）
│   └── artifact/              仓库在某一时点的完整拷贝
├── stream.log                 追加式增量流：每次发布/删除一条 CRC 帧记录
└── lock                       备份追加的进程间互斥锁
```

备份流按“操作序号”编号，每条记录用 `magic + 长度 + crc32` 帧封装。读取时
遇到不完整或校验失败的末帧即停止，因此末次变更只收到一半时自动退回到上一
个完整时点；下一次追加会先截断残帧再续写。全备只在首次写入时创建一次，
是两个已打开进程共享的同一份只读底稿，各自从中派生互不干扰。

设计要点：

- 块按 **sha256 内容寻址**，相同字节只存一份；清单只存数字块 id（每条
  8 字节），版本树共享绝大部分块；
- 块索引、版本日志都只追加，崩溃残留的不完整记录在重放时被忽略；
- 清单对象同样内容寻址命名，崩溃恢复可以幂等重放而不会重复发布。

## Python API

```python
from wavesnap import WaveRepo, CorruptionError

repo = WaveRepo("./repo")

v1 = repo.import_version(wave_bytes)          # 导入初版
print(repo.list_versions())                    # 列出版本

txn = repo.derive(v1, heartbeat=True)          # 从 v1 派生（可选心跳续租）
txn.insert(0, header_bytes)
txn.delete(1024, 256)
txn.replace(8192, 4096, new_bytes)
v2 = txn.commit()                              # 整批原子发布
# 事务继续以 v2 为底稿接收下一批……
txn.close()

bad = repo.verify(v2)                          # 不可读区间，[] 表示完好
data = repo.restore(v2)                        # 完整恢复（坏则抛异常）
part = repo.read_range(v2, 4096, 8192)         # 区间恢复

v3 = repo.trim(v2)                             # 剪除坏区间，发布干净新版本
repo.delete_version(v1)                        # 写墓碑
print(repo.gc())                               # 回收无主空间

# 连续备份
points = repo.backup_points()                  # 备份流中的完整时点
point = repo.backup_restore("./restored")      # 还原到最后一个完整时点
point = repo.backup_restore("./at-v2", upto=2) # 还原到指定操作序号
point = repo.backup_restore("./before-x", upto=points[3])
r2 = point.open()                              # 打开还原出的仓库
print(r2.restore(point.vid))
```

备份默认放在 `<repo>.backup`；可用 `WaveRepo(path, backup_root=...)` 指定
其他位置。`backup_restore(dest, upto=None)` 只读取全备与 `stream.log`，不
依赖原仓库目录。`upto` 可为操作序号或 `BackupPoint`，缺省为最后一个完整
时点（残帧会自动回退）。`RestoredPoint` 给出该时点的 `seq/op/vid/parent/
length`，`open()` 返回可正常查询与恢复的 `WaveRepo`。

异常都在 `wavesnap.errors` 下：`NotFound`、`CorruptionError`（带
`bad_ranges`）、`InvalidEdit`、`TransactionClosed`、`LeaseExpired`、
`Blocked`。

## 命令行

```bash
W="python3 -m wavesnap --repo ./repo"

$W init
$W import wave.bin
$W list
$W derive 1                         # 打印 txn id
$W edit 1 insert 4096 --file ins.bin
$W edit 1 delete 0 16
$W edit 1 replace 8192 4096 --hex 00ff00ff...
$W commit 1
$W verify 2                         # JSON: {"vid":2,"bad_ranges":[]}
$W restore 2 --start 4096 --end 8192 --out part.bin
$W restore 2 --out full.bin
$W trim 2
$W delete 1
$W gc
$W du                               # 仓库文件总字节数
$W backup-list                      # 列出备份流中的完整时点
$W backup-full                      # 确保只读全备已建立
$W backup-restore ./restored        # 只凭全备+流还原到最后一个完整时点
$W backup-restore ./at2 --upto 2    # 还原到指定操作序号
```

退出码：成功 0；参数/状态错误 1；对象不存在 2；损坏 3（同时在 stdout 打
印坏区间 JSON）；校验发现坏区间 4。

## 崩溃与并发模型

- 提交一批修订的顺序：编辑记录 fsync → 重新分块写块 → 写清单 →
  `COMMIT` 原子落盘 → **追加备份流** → 追加版本日志 → `PUBLISHED` 原子落盘。
  备份记录先于版本日志与 `PUBLISHED`，因此任何“成功可见”的变更必已在备份
  流中；崩溃后补发布时按 `vid` 去重，不会重复追加。
- 重开仓库时，带 `COMMIT` 而无 `PUBLISHED` 的批次按清单哈希幂等补发布；
  没有 `COMMIT` 的批次永远不可见，等租约过期后由 `gc` 回收。
- 租约默认 30 秒；长事务用 `derive(..., heartbeat=True)` 或 CLI
  `derive --heartbeat` 启动后台续租。优雅 `close()` 会写 `CLOSED` 标记，
  事务目录可立即被 GC 回收；被强制杀死的进程则等租约超时。
- `gc` 的存活根集合 = 所有未删除版本 + 租约有效事务的底稿和已发布批次，
  因此“派生等待时另一进程删除并回收底稿”不会破坏进行中的派生。

## 运行环境

Python 3.9+，仅使用标准库（`fcntl` 仅在 POSIX 上可用）。测试运行器以
`python3 -I` 隔离模式启动，避免工作目录中的同名模块污染导入。
