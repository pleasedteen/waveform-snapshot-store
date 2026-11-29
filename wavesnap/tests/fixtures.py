"""固定种子夹具：所有测试共享同一份可复现的 16 MiB 伪随机波形。

使用标准库 ``random.Random(20261128)`` 的 MT19937 流，纯本地、无外部依赖。

修订序列刻意制造“错位”：

* 在开头插入 **1 字节**（而非整块），使后续逻辑流相对原始块边界整体偏移；
* 32 次 4 KiB 等长替换的位置都**错开块边界**，覆盖块内切分、跨界删除/替换
  等边界情形，而不是只走整块复用的快速路径。
"""

import random

SEED = 20261128
WAVE_SIZE = 16 * 1024 * 1024        # 16 MiB 初版
BLOCK = 4096
INSERT_SIZE = 1                     # 开头插入 1 字节
REPLACE_SIZE = 4096                 # 32 次等长替换，每次 4 KiB
N_REPLACEMENTS = 32
# 仓库总长度相对初版最多增加 2 MiB
MAX_REPO_GROWTH = 2 * 1024 * 1024
# 恢复任意 4 KiB 区间时，实际读入的仓库正文上限（含校验/解码）
MAX_RANGE_READ_BYTES = 256 * 1024


def make_wave():
    """生成 16 MiB 固定伪随机波形。"""
    rng = random.Random(SEED)
    return bytes(rng.getrandbits(8) for _ in range(WAVE_SIZE))


def make_insert_blob():
    """开头插入用的 1 字节固定数据（与波形不同的可识别模式）。"""
    rng = random.Random(SEED + 1)
    return bytes(rng.getrandbits(8) for _ in range(INSERT_SIZE))


def make_replacement_blob(i):
    """第 i 次替换用的 4 KiB 固定数据。"""
    rng = random.Random(SEED + 100 + i)
    return bytes(rng.getrandbits(8) for _ in range(REPLACE_SIZE))


def replacement_positions():
    """32 个互不相同、**错开块边界**的替换位置（插入 1 字节后的逻辑流坐标）。

    每个位置落在各自的均匀分区内（彼此不重叠），并保证 ``pos - INSERT_SIZE``
    不是 4096 的整数倍，即相对原始块边界有非零偏移。
    """
    step = WAVE_SIZE // N_REPLACEMENTS
    span = step - REPLACE_SIZE - 2          # 分区内可用的起始偏移范围
    out = []
    for i in range(N_REPLACEMENTS):
        delta = 1 + (i * 7919) % span       # 分区内偏移，>= 1
        # 保证替换起点不落在（原始）块边界上。
        while delta % BLOCK == 0:
            delta += 1
        out.append(INSERT_SIZE + i * step + delta)
    return out


def expected_final_wave():
    """在内存中按相同修订序列重放，得到最终版本的期望内容。"""
    wave = bytearray(make_wave())
    wave[0:0] = make_insert_blob()
    for i, pos in enumerate(replacement_positions()):
        wave[pos:pos + REPLACE_SIZE] = make_replacement_blob(i)
    return bytes(wave)
