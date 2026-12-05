"""公共定义：内置更新包、等长分片、XOR 编解码、UDP 报文协议与套接字工具。

报文一律走 UDP，载荷为 UTF-8 JSON（二进制片数据用 hex 编码），便于联调抓包观察。
报文类型：
  reset       发端 -> 收端（带 target）：重置收端并设置初始缺片
  round_begin 发端 -> 收端（带 target）：宣布新一轮及该端本轮要丢的包序号
  data        发端 -> 收端（组播/逐播）：原片 raw 或两片 XOR
  receipt     收端 -> 发端（单播回执）：实收回执，带回当前缺片表
"""
from __future__ import annotations

import json
import socket
import struct
from typing import Dict, Tuple

# ---- 内置更新包参数 ---------------------------------------------------------
FRAG_SIZE = 64          # 等长分片大小（字节）
ORIG_LEN = 500          # 原始更新包长度，最后一片补零到等长
K = 8                   # 分片数 = ceil(500/64)
RECEIVER_IDS = ("r1", "r2", "r3")

# ---- UDP 默认参数 -----------------------------------------------------------
DEFAULT_MCAST_GROUP = "239.255.42.99"
DEFAULT_UDP_PORT = 5000
RECEIPT_WAIT_SECONDS = 0.8


def build_package() -> Tuple[bytes, list[bytes], str]:
    """生成确定性的内置更新包，返回（原始数据, 等长分片列表, 整包 sha256 摘要）。"""
    import hashlib

    data = bytes((i * 31 + 7) & 0xFF for i in range(ORIG_LEN))
    padded = data + b"\x00" * ((-len(data)) % FRAG_SIZE)
    frags = [
        padded[off: off + FRAG_SIZE]
        for off in range(0, len(padded), FRAG_SIZE)
    ]
    return data, frags, hashlib.sha256(data).hexdigest()


PACKAGE_DATA, FRAGMENTS, PACKAGE_DIGEST = build_package()
assert len(FRAGMENTS) == K
assert all(len(f) == FRAG_SIZE for f in FRAGMENTS)


def xor_bytes(a: bytes, b: bytes) -> bytes:
    """等长两片异或。"""
    if len(a) != len(b):
        raise ValueError("XOR 要求两片等长")
    return bytes(x ^ y for x, y in zip(a, b))


def encode(msg: dict) -> bytes:
    return json.dumps(msg, separators=(",", ":")).encode("utf-8")


def decode(raw: bytes) -> dict:
    return json.loads(raw.decode("utf-8"))


# ---- UDP 套接字 --------------------------------------------------------------
def make_receiver_socket(mode: str, bind_port: int, group: str) -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("", bind_port))
    if mode == "multicast":
        mreq = struct.pack("4sl", socket.inet_aton(group), socket.INADDR_ANY)
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
    sock.settimeout(0.5)
    return sock


def make_sender_socket(bind_port: int, multicast: bool = False,
                       mcast_ttl: int = 1) -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("", bind_port))
    if multicast:
        # 容器 bridge 网络跨网段需要 TTL>1；同时允许组播回环到本机
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL,
                        struct.pack("b", mcast_ttl))
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)
    sock.settimeout(0.25)
    return sock


def udp_send(
    sock: socket.socket,
    mode: str,
    msg: dict,
    group: str,
    port: int,
    targets: Dict[str, Tuple[str, int]],
) -> None:
    """组播模式发到组播组；单播模式给每个接收端各发一份副本。"""
    raw = encode(msg)
    if mode == "multicast":
        sock.sendto(raw, (group, port))
    else:
        for addr in targets.values():
            sock.sendto(raw, tuple(addr))


def parse_targets(env_value: str) -> Dict[str, Tuple[str, int]]:
    """解析 UNICAST_TARGETS 环境变量，形如 {"r1":["127.0.0.1",5001]}。"""
    if not env_value:
        return {}
    raw = json.loads(env_value)
    return {rid: (host, int(port)) for rid, (host, port) in raw.items()}
