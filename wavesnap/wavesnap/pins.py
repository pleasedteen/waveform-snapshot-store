"""读固定（read pin）：让进行中的读在无锁条件下钉住所选版本。

背景
====
``verify`` / ``restore`` / ``read_range`` 选定一个版本后，需要读取该版本清单
引用的全部（或部分）块。这些块读取**不持有**仓库 ``flock``：读进程可能在
读到一半时被暂停（SIGSTOP）、被调度挂起很久，若让读也参与文件锁，另一个
进程的 ``delete_version`` + ``gc`` 就会被无限期阻塞。

固定机制因此完全**无锁**：

* 读在选定版本后，于 ``pins/`` 目录原子写入一个 pin 文件，登记自己的进程号、
  版本清单名以及将要读取的全部块 id；
* ``gc`` 持锁扫描 ``pins/``：进程仍存活的 pin 作为存活根，其清单与块一律
  保留（即使该版本已被写墓碑）；进程已不存在的 pin 视为遗留，直接回收；
* 读结束后删除自己的 pin。进程被强杀时 pin 来不及删除，但 ``gc`` 通过
  ``os.kill(pid, 0)`` 判定进程已死，下一次回收即可释放它独占的数据。

被 SIGSTOP 暂停的进程仍然存活（``kill -0`` 成功），因此它 pin 住的快照会被
完整保留，读恢复后按原快照完成；它本身不持锁，故不阻塞任何写或回收。

pin 文件布局（二进制）::

    magic(8B) = b"WSNPIN1\n"
    pid(uint32)
    born_time(double)            创建时的 time.time()，仅用于诊断
    manifest sha256(32B)        清单文件名（十六进制名对应的原始摘要）
    count(uint32)               随后的块 id 数量
    block_id(uint32) * count
"""

import os
import struct
import time

from .blockstore import HASH_LEN, atomic_write, fsync_dir

MAGIC = b"WSNPIN1\n"
HEADER = struct.Struct(">8sId32sI")
BLOCK_ID = struct.Struct(">I")
PIN_SUFFIX = ".pin"

# 同一进程内的 pin 序号，配合 pid 生成唯一文件名。
_counter = 0


def _next_name(pid):
    global _counter
    _counter += 1
    return "%d-%08d%s" % (pid, _counter, PIN_SUFFIX)


class ReadPin:
    """一次读对某个版本快照的固定。

    用 :meth:`release` 或 ``with`` 在读完后释放；进程异常退出时由 GC 依据
    进程存活情况回收遗留 pin。
    """

    def __init__(self, path, pid, manifest_name, block_ids, born_time):
        self.path = path
        self.pid = pid
        self.manifest_name = manifest_name
        self.block_ids = tuple(block_ids)
        self.born_time = born_time
        self.released = False

    def release(self):
        if self.released:
            return
        self.released = True
        try:
            os.remove(self.path)
        except FileNotFoundError:
            pass

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.release()
        return False


def create_pin(pins_dir, manifest_name, block_ids, durable=True):
    """原子创建一个 pin 文件并返回 :class:`ReadPin`。

    不获取任何仓库锁：pin 写入本身是 ``临时文件 + rename`` 的原子操作，GC
    持锁扫描时要么看不到、要么看到完整的 pin。

    pin 不参与仓库锁，因此并发 GC 的 ``.tmp`` 清扫理论上可能在 rename 前
    删掉临时文件；这里对 OSError 做有限次重试（每次换唯一文件名），保证
    读固定建立不被后台回收打断。
    """
    os.makedirs(pins_dir, exist_ok=True)
    pid = os.getpid()
    born = time.time()
    digest = bytes.fromhex(manifest_name)
    body = bytearray()
    body += HEADER.pack(MAGIC, pid, born, digest, len(block_ids))
    for bid in block_ids:
        body += BLOCK_ID.pack(int(bid))
    payload = bytes(body)
    last_exc = None
    for _attempt in range(5):
        path = os.path.join(pins_dir, _next_name(pid))
        try:
            atomic_write(path, payload, durable=durable)
            if durable:
                fsync_dir(pins_dir)
            return ReadPin(path, pid, manifest_name, tuple(block_ids), born)
        except OSError as exc:  # 临时文件可能被并发 GC 的 .tmp 清扫移除
            last_exc = exc
    raise last_exc


def parse_pin(data):
    """解析 pin 字节，返回 ``(pid, manifest_name, block_ids)``。

    任何结构异常都抛 ``ValueError``，调用方据此把损坏 pin 当作遗留回收。
    """
    if len(data) < HEADER.size or data[: len(MAGIC)] != MAGIC:
        raise ValueError("pin 魔数不匹配")
    _magic, pid, _born, digest, count = HEADER.unpack_from(data, 0)
    pos = HEADER.size
    if pos + count * BLOCK_ID.size != len(data):
        raise ValueError("pin 块 id 数量与文件长度不一致")
    block_ids = []
    for _ in range(count):
        (bid,) = BLOCK_ID.unpack_from(data, pos)
        block_ids.append(bid)
        pos += BLOCK_ID.size
    return pid, digest.hex(), block_ids


def pid_alive(pid):
    """进程是否仍存活。信号 0 不实际发信号，只做存在性/权限检查。"""
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        # 进程存在但无权发信号：仍视为存活，保守保留其 pin。
        return True
    except OSError:
        return False
    return True


def iter_pin_files(pins_dir):
    """枚举 pin 目录下的普通 pin 文件，返回 ``[(path, name), ...]``。"""
    if not os.path.isdir(pins_dir):
        return []
    out = []
    for name in os.listdir(pins_dir):
        if name.endswith(PIN_SUFFIX):
            out.append((os.path.join(pins_dir, name), name))
    return out
