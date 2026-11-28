"""固定种子夹具：所有测试共享同一份可复现的 16 MiB 伪随机波形。

使用标准库 ``random.Random(20261128)`` 的 MT19937 流，纯本地、无外部依赖。
"""

import random

SEED = 20261128
WAVE_SIZE = 16 * 1024 * 1024        # 16 MiB 初版
BLOCK = 4096
INSERT_SIZE = 4096                  # 开头插入 4 KiB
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
    """开头插入用的 4 KiB 固定数据（与波形不同的可识别模式）。"""
    rng = random.Random(SEED + 1)
    return bytes(rng.getrandbits(8) for _ in range(INSERT_SIZE))


def make_replacement_blob(i):
    """第 i 次替换用的 4 KiB 固定数据。"""
    rng = random.Random(SEED + 100 + i)
    return bytes(rng.getrandbits(8) for _ in range(REPLACE_SIZE))


def replacement_positions():
    """32 个互不相同、4 KiB 对齐的替换位置（在插入 4 KiB 后的逻辑流上）。

    均匀分布在 16 MiB 逻辑空间中，避开最开头的插入区域。
    """
    return [INSERT_SIZE + i * (WAVE_SIZE // N_REPLACEMENTS)
            for i in range(N_REPLACEMENTS)]


def expected_final_wave():
    """在内存中按相同修订序列重放，得到最终版本的期望内容。"""
    wave = bytearray(make_wave())
    wave[0:0] = make_insert_blob()
    for i, pos in enumerate(replacement_positions()):
        wave[pos:pos + REPLACE_SIZE] = make_replacement_blob(i)
    return bytes(wave)
