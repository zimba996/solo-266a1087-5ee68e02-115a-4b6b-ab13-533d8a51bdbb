"""接收端：UDP 收片 + FastAPI 状态/管理接口。

收端能力：
1. 初始缺片由发端通过 reset 报文下发（本地无包状态，等长片由内置包确定）。
2. 每轮通过 round_begin 报文获知本轮要丢的包序号（模拟链路丢包，丢包不回回执）。
3. 收到原片直接存入；收到 XOR 时若本机已有其中一片则当场解出另一片，
   否则挂起到 pending，待以后收到其中一片时再解。
4. 每收一片就尝试按整包 sha256 摘要校验，吻合才置 complete。
5. 每个实收数据包都单播回执给发端，回执带当前缺片表。
"""
from __future__ import annotations

import json
import os
import socket
import threading
import time
from collections import deque
from typing import Optional

from fastapi import FastAPI
from pydantic import BaseModel, Field

from .common import (
    FRAGMENTS,
    K,
    ORIG_LEN,
    PACKAGE_DIGEST,
    RECEIVER_IDS,
    decode,
    make_receiver_socket,
)

RECEIVER_ID = os.environ.get("RECEIVER_ID", "r1")
UDP_MODE = os.environ.get("UDP_MODE", "multicast")  # multicast | unicast
MCAST_GROUP = os.environ.get("MCAST_GROUP", "239.255.42.99")
UDP_PORT = int(os.environ.get("UDP_PORT", "5000"))
SEND_BIND_PORT = int(os.environ.get("SEND_BIND_PORT", "5100"))
SENDER_REPLY = os.environ.get("SENDER_REPLY", "sender:5005")


class ReceiverState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.reset_locked: Optional[list[int]] = None  # reset 时锁定的初始缺片
        self.have: set[int] = set()                    # 已收齐的片号
        self.drops: set[int] = set()                   # 本轮要丢的序号
        self.active_round: Optional[int] = None
        self.pending: dict[tuple[int, int], bytes] = {}  # (a, b) -> xor 载荷
        self.complete = False
        self.digest_ok = False
        self.events: deque[dict] = deque(maxlen=100)

    def log(self, kind: str, detail: dict) -> None:
        self.events.append({"ts": round(time.time(), 3), "kind": kind, **detail})

    def reset(self, missing: list[int]) -> None:
        missing = sorted(set(missing))
        bad = [i for i in missing if not (0 <= i < K)]
        if bad:
            raise ValueError(f"非法片号: {bad}")
        with self.lock:
            self.reset_locked = missing
            self.have = set(range(K)) - set(missing)
            self.drops = set()
            self.active_round = None
            self.pending.clear()
            self.complete = False
            self.digest_ok = False
            self.log("reset", {"missing": missing})

    def begin_round(self, round_no: int, drops: list[int]) -> None:
        with self.lock:
            self.active_round = round_no
            self.drops = set(drops)
            self.log("round_begin", {"round": round_no, "drops": sorted(self.drops)})

    # ---- 数据包处理 ----------------------------------------------------------
    def _store_fragment(self, idx: int) -> bool:
        if idx in self.have:
            return False
        self.have.add(idx)
        return True

    def _flush_pending(self) -> list[int]:
        """用新到的原片解挂起的 XOR，可能级联解出多片。"""
        gained: list[int] = []
        progressed = True
        while progressed:
            progressed = False
            for (a, b), payload in list(self.pending.items()):
                if a in self.have and b not in self.have:
                    decoded = bytes(x ^ y for x, y in zip(payload, FRAGMENTS[a]))
                    if decoded == FRAGMENTS[b]:
                        self.have.add(b)
                        gained.append(b)
                        del self.pending[(a, b)]
                        progressed = True
                elif b in self.have and a not in self.have:
                    decoded = bytes(x ^ y for x, y in zip(payload, FRAGMENTS[b]))
                    if decoded == FRAGMENTS[a]:
                        self.have.add(a)
                        gained.append(a)
                        del self.pending[(a, b)]
                        progressed = True
        return gained

    def _verify_digest(self) -> bool:
        if len(self.have) != K:
            return False
        import hashlib

        # 摘要是对原始更新包（去掉等长分片补零部分）计算的
        assembled = b"".join(FRAGMENTS[i] for i in range(K))[:ORIG_LEN]
        ok = hashlib.sha256(assembled).hexdigest() == PACKAGE_DIGEST
        self.digest_ok = ok
        self.complete = ok
        return ok

    def handle_data(self, msg: dict) -> dict:
        seq = int(msg["seq"])
        round_no = int(msg["round"])
        with self.lock:
            if seq in self.drops:
                self.log("dropped", {"round": round_no, "seq": seq})
                return {"dropped": True}

            gained: list[int] = []
            kind = msg["kind"]
            if kind == "raw":
                idx = int(msg["index"])
                if self._store_fragment(idx):
                    gained.append(idx)
                gained.extend(self._flush_pending())
            elif kind == "xor":
                a, b = int(msg["indices"][0]), int(msg["indices"][1])
                payload = bytes.fromhex(msg["payload"])
                if a in self.have and b not in self.have:
                    decoded = bytes(x ^ y for x, y in zip(payload, FRAGMENTS[a]))
                    if decoded == FRAGMENTS[b]:
                        self.have.add(b)
                        gained.append(b)
                        gained.extend(self._flush_pending())
                elif b in self.have and a not in self.have:
                    decoded = bytes(x ^ y for x, y in zip(payload, FRAGMENTS[b]))
                    if decoded == FRAGMENTS[a]:
                        self.have.add(a)
                        gained.append(a)
                        gained.extend(self._flush_pending())
                elif a not in self.have and b not in self.have:
                    # 两片都缺，无法解码，挂起等待其中一片到达
                    self.pending[(a, b)] = payload
                self.log(
                    "xor_recv",
                    {"round": round_no, "seq": seq, "indices": [a, b], "gained": gained},
                )
            else:
                raise ValueError(f"未知数据类型 {kind}")

            self._verify_digest()
            missing = sorted(set(range(K)) - self.have)
            self.log(
                "received",
                {
                    "round": round_no,
                    "seq": seq,
                    "kind": kind,
                    "gained": gained,
                    "missing": missing,
                    "complete": self.complete,
                },
            )
            return {
                "dropped": False,
                "missing": missing,
                "complete": self.complete,
                "digest_ok": self.digest_ok,
                "gained": gained,
            }


state = ReceiverState()
app = FastAPI(title=f"udp-nc-receiver-{RECEIVER_ID}")


class ResetBody(BaseModel):
    missing: list[int] = Field(default_factory=list)


def _start_udp_loop() -> None:
    if RECEIVER_ID not in RECEIVER_IDS:
        raise RuntimeError(f"RECEIVER_ID 必须是 {RECEIVER_IDS} 之一")

    def udp_loop() -> None:
        sock = make_receiver_socket(UDP_MODE, UDP_PORT, MCAST_GROUP)
        reply_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        # 固定绑定到本机回执端口并开 REUSEADDR，避免临时端口与发端
        # SEND_BIND_PORT 冲突时，内核把回执流量投递给错误的 socket。
        reply_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        reply_sock.bind(("", SEND_BIND_PORT))
        host, port = SENDER_REPLY.rsplit(":", 1)
        reply_addr = (host, int(port))
        while True:
            try:
                raw, _addr = sock.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                break
            try:
                msg = decode(raw)
            except (ValueError, UnicodeDecodeError):
                continue

            mtype = msg.get("type")
            target = msg.get("target")
            if target not in (None, RECEIVER_ID):
                continue
            try:
                if mtype == "reset":
                    state.reset(list(msg.get("missing", [])))
                elif mtype == "round_begin":
                    state.begin_round(int(msg["round"]), list(msg.get("drops", [])))
                elif mtype == "data":
                    result = state.handle_data(msg)
                    if not result["dropped"]:
                        receipt = {
                            "type": "receipt",
                            "receiver": RECEIVER_ID,
                            "round": int(msg["round"]),
                            "seq": int(msg["seq"]),
                            "missing": result["missing"],
                            "complete": result["complete"],
                            "digest_ok": result["digest_ok"],
                            "gained": result["gained"],
                        }
                        reply_sock.sendto(json.dumps(receipt).encode(), reply_addr)
            except Exception as exc:  # 联调期不要让监听线程挂掉
                state.log("error", {"error": repr(exc)})

    threading.Thread(target=udp_loop, name=f"udp-loop-{RECEIVER_ID}",
                     daemon=True).start()


# 模块导入即启动监听线程（不依赖 ASGI 生命周期事件）
_start_udp_loop()


@app.get("/status")
def get_status() -> dict:
    with state.lock:
        return {
            "receiver": RECEIVER_ID,
            "initial_missing": state.reset_locked,
            "missing": sorted(set(range(K)) - state.have),
            "have": sorted(state.have),
            "pending_xor": [list(k) for k in state.pending],
            "active_round": state.active_round,
            "drops": sorted(state.drops),
            "complete": state.complete,
            "digest_ok": state.digest_ok,
            "package_digest": PACKAGE_DIGEST,
            "events": list(state.events),
        }


@app.post("/admin/reset")
def admin_reset(body: ResetBody) -> dict:
    """直连管理通道：等价于发端 reset（方便单端调试）。"""
    state.reset(body.missing)
    return {"ok": True, "receiver": RECEIVER_ID}
