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

## 一条命令跑测试

```bash
./run_tests.sh
```

固定种子夹具（`tests/fixtures.py`，标准库 MT19937，种子 `20261128`）构造
16 MiB 伪随机波形，在开头插入 4 KiB，再在 32 个不同位置各做一次 4 KiB
等长替换，每步保留一版。测试断言：

- 仓库文件总长度相对 16 MiB 初版增长 **不超过 2 MiB**（实测约 1.35 MiB）；
- 从全新进程恢复任一版本的任意 4 KiB 区间，实际读入的仓库正文（含校验与
  解码所读）**不超过 256 KiB**（实测约 36 KiB；即使把打开仓库时读取索引
  和版本日志的字节也算入，也仅约 203 KiB）；
- `./run_tests.sh` 共运行 25 个测试，覆盖三个崩溃注入点（编辑落盘后、
  COMMIT 后、版本日志追加后）的原子性与幂等恢复，以及
  `tests/test_rolling_retention.py` 的八份 2 MiB 波形轮换场景。

## 2 MiB × 8 滚动轮换与回收预算

`tests/test_rolling_retention.py` 复现题目中的长期双进程场景：

1. 固定种子生成八份内容互不相同的 2 MiB 伪随机波形 W1..W8；
2. 每份经派生事务整段替换并发布，结束事务后删除上一版，再由长期打开的
   回收句柄执行 `gc()`；
3. 每个静止点断言 `repo_size(repo) <= 2 MiB + 64 KiB`。实测最终仓库约
   `2,122,666` 字节（数据正好 `2,097,152` 字节，全部元数据约 25 KiB，
   距上限还有约 39 KiB）；
4. 最后把 W1 作为全新 v9 换回（即使 W1 的旧块和旧索引记录已被回收），
   重开仓库后默认只列出 v9，`restore(9)` 与 W1 完全一致；
   `list_versions(include_deleted=True)` 仍能查到 v1..v9 以及
   v1..v8 的删除墓碑；
5. 最后一批在 `PUBLISHED` 后、`Txn.commit()` 返回版本号前以
   `WAVESNAP_CRASH=post_published` 强制退出；长期打开的回收句柄随后
   `gc()` 仍能幂等补状态、保留最新版；强制崩溃事务租约过期后再次 GC，
   旧底稿和事务目录被回收，仓库回到预算内。

关键机制是：`versions.log` 永远只追加（历史编号和删除记录不丢），而
`index.log` 在 GC 后原子压缩为只含存活块 ID 的紧凑索引；GC 和写路径在
仓库锁内重新加载索引、版本日志与 meta 水位，避免长期运行的采集/回收进程
使用过期缓存误删新数据或回退版本号。

## 仓库布局

```
<repo>/
├── blocks/aa/<64位sha256>     不可变 4 KiB 块对象，按哈希前两分片
├── index.log                  块索引：id -> (sha256, 长度)；写入追加，GC 后原子压缩
├── manifests/<sha256>         不可变版本清单（块 id + 段长度数组）
├── versions.log               追加式版本日志（版本记录与墓碑）
├── txn/<tid>/                 派生事务：编辑日志、COMMIT/PUBLISHED、租约
├── lock                       flock 进程间互斥锁
└── meta.json                  版本号/事务号分配水位
```

设计要点：

- 块按 **sha256 内容寻址**，相同字节只存一份；清单只存数字块 id（每条
  8 字节），版本树共享绝大部分块；
- `versions.log` 只追加，永久保存版本记录与墓碑；`index.log` 记录块 id
  到哈希/长度的映射，正常写入时追加，GC 回收后会在仓库锁内通过临时文件
  + rename 原子压缩为仅含存活块的索引（存活块 id 不变）。因此八轮
  2 MiB 全量波形轮换后，索引约 20 KiB，不会随历史轮次无限增长；
- 索引、版本日志的崩溃残留不完整记录在重放时被忽略；索引压缩本身也是
  原子替换，崩溃在 rename 前时旧索引仍可继续工作；
- 清单对象同样内容寻址命名，崩溃恢复可以幂等重放而不会重复发布；
- 已发布批次的大块 `edit_*` 载荷在 `PUBLISHED` 后或崩溃恢复时删除，只
  保留很小的 `COMMIT/PUBLISHED` 标记；长期打开的采集/回收句柄在写和
  GC 的持锁路径上重新加载索引、版本日志及 meta 分配水位。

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
  `COMMIT` 原子落盘 → 追加版本日志 → `PUBLISHED` 原子落盘 → 删除本批
  编辑载荷。
- 重开仓库时，带 `COMMIT` 而无 `PUBLISHED` 的批次按清单哈希幂等补发布；
  没有 `COMMIT` 的批次永远不可见，等租约过期后由 `gc` 回收。
  `WAVESNAP_CRASH=pre_commit|post_commit|post_log|post_published`
  分别在四个注入点强制退出；`post_published` 模拟“发布已确定，但
  `commit()` 还没把版本号返回给写进程”。
- 长期打开的回收进程执行 `gc()` 时会先在锁内重载块索引和版本日志并做
  崩溃恢复，因此另一个进程刚发布的版本不会因本进程缓存过旧而被误回收。
- 租约默认 30 秒；长事务用 `derive(..., heartbeat=True)` 或 CLI
  `derive --heartbeat` 启动后台续租。优雅 `close()` 会写 `CLOSED` 标记，
  事务目录可立即被 GC 回收；被强制杀死的进程则等租约超时。
- `gc` 的存活根集合 = 所有未删除版本 + 租约有效事务的底稿和已发布批次，
  因此“派生等待时另一进程删除并回收底稿”不会破坏进行中的派生。GC 最后
  会压缩块索引，使轮换场景的全部文件总长度稳定在一份 2 MiB 波形加少量
  元数据的预算内。

## 运行环境

Python 3.9+，仅使用标准库（`fcntl` 仅在 POSIX 上可用）。测试运行器以
`python3 -I` 隔离模式启动，避免工作目录中的同名模块污染导入。
