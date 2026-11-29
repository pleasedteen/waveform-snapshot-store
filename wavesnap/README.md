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
- **读不阻塞回收、回收不打断读**：`verify`/`restore`/`read_range`/`trim`
  的读阶段不持文件锁，而是在选定版本后于 `pins/` 目录原子写一个**读固定
  （read pin）**，登记进程号、清单与将要读取的块 id。`gc` 把存活进程的
  pin 当作存活根：被暂停（SIGSTOP）的读不阻塞任何写或回收，但其原快照被
  完整保留，读恢复后按固定时的快照完成；进程被强杀后遗留的 pin 由 `gc`
  依据进程存活情况回收，下一次回收即释放它独占的数据。墓碑对早先打开的
  实例同样即时生效（读路径无锁、stat 驱动的日志刷新）。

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
- 全套 36 个测试在约 12 秒内完成，预算 80 秒。测试覆盖三个崩溃注入点
  （编辑落盘后、COMMIT 后、版本日志追加后）的原子性与幂等恢复，以及读
  固定与后台回收的本地多进程并发（挂起/SIGSTOP/强杀/墓碑可见性）。

## 仓库布局

```
<repo>/
├── blocks/aa/<64位sha256>     不可变 4 KiB 块对象，按哈希前两分片
├── index.log                  追加式块索引：id -> (sha256, 长度)
├── manifests/<sha256>         不可变版本清单（块 id + 段长度数组）
├── versions.log               追加式版本日志（版本记录与墓碑）
├── txn/<tid>/                 派生事务：编辑日志、COMMIT/PUBLISHED、租约
├── pins/<pid>-<seq>.pin       进行中的读固定（无锁；GC 按进程存活判定）
├── lock                       flock 进程间互斥锁
└── meta.json                  版本号/事务号分配水位
```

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

# 需要跨多个操作稳定钉住某版本快照时，可手动建立读固定（with 自动释放）
with repo.pin_version(v2) as pin:
    manifest = pin.manifest                    # 固定时的清单快照
    block_ids = pin.block_ids                  # GC 不会回收这些块

v3 = repo.trim(v2)                             # 剪除坏区间，发布干净新版本
repo.delete_version(v1)                        # 写墓碑
print(repo.gc())                               # 回收无主空间
```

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
```

退出码：成功 0；参数/状态错误 1；对象不存在 2；损坏 3（同时在 stdout 打
印坏区间 JSON）；校验发现坏区间 4。

## 崩溃与并发模型

- 提交一批修订的顺序：编辑记录 fsync → 重新分块写块 → 写清单 →
  `COMMIT` 原子落盘 → 追加版本日志 → `PUBLISHED` 原子落盘。
- 重开仓库时，带 `COMMIT` 而无 `PUBLISHED` 的批次按清单哈希幂等补发布；
  没有 `COMMIT` 的批次永远不可见，等租约过期后由 `gc` 回收。
- 租约默认 30 秒；长事务用 `derive(..., heartbeat=True)` 或 CLI
  `derive --heartbeat` 启动后台续租。优雅 `close()` 会写 `CLOSED` 标记，
  事务目录可立即被 GC 回收；被强制杀死的进程则等租约超时。
- `gc` 的存活根集合 = 所有未删除版本 + 租约有效事务的底稿和已发布批次 +
  存活进程读固定（pin）的清单与块，因此“派生等待时另一进程删除并回收底稿”
  不会破坏进行中的派生，进行中的读也不会被回收打断。

## 读固定与回收的并发模型

读操作（校验、完整恢复、区间恢复、剪除的扫描阶段）选定版本后，会调用
`pin_version(vid)` 建立一个无锁读固定，读完在 `finally` 中释放：

1. 先无锁刷新版本日志（仅 `stat` 比较长度，未增长则零读取），拒绝已写
   墓碑的版本；
2. 读取版本清单，把清单名与全部块 id 原子写入 `pins/<pid>-<seq>.pin`
   （临时文件 + rename，不持有 `flock`）；
3. 固定落盘后再刷新一次日志：若墓碑恰好在“检查—写固定”之间提交，新读
   立即失败并回收刚写的固定，杜绝读到已删除版本；
4. 此后按固定时的清单快照读取块，期间任何 `delete_version` + `gc` 都
   不能回收这些块；
5. `gc` 持锁扫描 `pins/`：`os.kill(pid, 0)` 判定进程仍存活的固定作为
   存活根；进程已结束（正常退出已自行删除固定；被强杀则文件残留）的
   固定被回收，其独占数据在下一次 `gc` 释放。

由于读全程不持有仓库锁，被 `SIGSTOP` 暂停的读进程不会阻塞另一个进程的
删除与回收；又因为固定按进程存活判定，暂停进程钉住的快照会保留到它恢复
读完。墓碑通过读路径的日志刷新对长寿命实例即时可见，无需重开仓库。

## 运行环境

Python 3.9+，仅使用标准库（`fcntl` 仅在 POSIX 上可用）。测试运行器以
`python3 -I` 隔离模式启动，避免工作目录中的同名模块污染导入。
