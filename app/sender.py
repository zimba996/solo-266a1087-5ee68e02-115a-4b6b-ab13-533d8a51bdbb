"""发端：FastAPI 控制面 + 独立 UDP 工作线程 + 回执驱动的贪心选片。

架构要点：
  HTTP 事件循环线程绝不能做阻塞式 recvfrom（会卡死 uvicorn）。
  所有 UDP 收发集中在一个 daemon 工作线程：
    - 控制请求通过 cmd 队列下发（reset / round_begin / data）
    - 回执通过 receipt 队列回收
  HTTP 线程只做编排、HTTP 状态汇总和选片计算。

选片规则（每一轮、每个发包名额执行一次）：
  候选 A：任一缺片 i 的原片 raw(i)
  候选 B：任一两片组合 (i, j) 的 XOR，且至少一端恰缺其中一片、持有另一片
          （该端凭本机另一片可当场解码）
  打分：候选能让多少台接收端当场补到缺片。
  取分最高者；同分时 XOR 优先（一包可互补多端、编码收益高），原片兜底；
  再同分时取片号/组合最小，保证选择确定可复现。
丢掉的包也占当轮额度；每轮结束通过各端 HTTP /status 权威汇总仍缺片号。
"""
from __future__ import annotations

import json
import os
import queue
import socket
import threading
import time
from collections import deque
from typing import Dict, List, Optional, Tuple

import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from .common import (
    DEFAULT_UDP_PORT,
    FRAG_SIZE,
    FRAGMENTS,
    K,
    PACKAGE_DIGEST,
    RECEIVER_IDS,
    RECEIPT_WAIT_SECONDS,
    decode,
    make_sender_socket,
    parse_targets,
    udp_send,
    xor_bytes,
)

UDP_MODE = os.environ.get("UDP_MODE", "multicast")  # multicast | unicast
MCAST_GROUP = os.environ.get("MCAST_GROUP", "239.255.42.99")
UDP_PORT = int(os.environ.get("UDP_PORT", str(DEFAULT_UDP_PORT)))
RECEIVER_BASE_URLS = json.loads(
    os.environ.get(
        "RECEIVER_BASE_URLS",
        json.dumps(
            {
                "r1": "http://127.0.0.1:8001",
                "r2": "http://127.0.0.1:8002",
                "r3": "http://127.0.0.1:8003",
            }
        ),
    )
)
UNICAST_TARGETS = parse_targets(os.environ.get("UNICAST_TARGETS", ""))


class UdpWorker:
    """独占 UDP socket 的后台线程：命令下发 + 回执回收，绝不碰事件循环。"""

    def __init__(self, bind_port: int) -> None:
        self.sock = make_sender_socket(
            bind_port, multicast=(UDP_MODE == "multicast"), mcast_ttl=4
        )
        self.cmd_q: "queue.Queue[dict]" = queue.Queue()
        self.receipt_q: "queue.Queue[dict]" = queue.Queue()
        self._stop = threading.Event()
        self.thread = threading.Thread(target=self._run, name="udp-worker", daemon=True)
        self.thread.start()

    def _run(self) -> None:
        while not self._stop.is_set():
            # 优先把积压命令发完
            try:
                while True:
                    cmd = self.cmd_q.get_nowait()
                    if cmd.get("_shutdown"):
                        return
                    self._transmit(cmd)
            except queue.Empty:
                pass
            # 再收一批回执（短超时，保持命令响应及时）
            self.sock.settimeout(0.1)
            try:
                raw, _addr = self.sock.recvfrom(65535)
                msg = decode(raw)
                if msg.get("type") == "receipt" and msg.get("receiver") in RECEIVER_IDS:
                    self.receipt_q.put(msg)
            except socket.timeout:
                continue
            except (ValueError, UnicodeDecodeError):
                continue

    def _transmit(self, msg: dict) -> None:
        udp_send(self.sock, UDP_MODE, msg, MCAST_GROUP, UDP_PORT, UNICAST_TARGETS)

    def send(self, msg: dict) -> None:
        self.cmd_q.put(msg)

    def collect(self, timeout: float) -> List[dict]:
        got: List[dict] = []
        deadline = time.monotonic() + timeout
        while True:
            remain = deadline - time.monotonic()
            if remain <= 0:
                return got
            try:
                got.append(self.receipt_q.get(timeout=min(0.15, remain)))
            except queue.Empty:
                if time.monotonic() >= deadline:
                    return got

    def stop(self) -> None:
        self._stop.set()
        self.cmd_q.put({"_shutdown": True})


class InitBody(BaseModel):
    missing: Dict[str, List[int]] = Field(
        ..., description="各端初始缺片表，如 {\"r1\":[0,3],\"r2\":[3],\"r3\":[]}"
    )


class RoundBody(BaseModel):
    round: int = Field(..., ge=1, description="轮次序号，从 1 开始")
    budget: int = Field(..., ge=1, description="本轮发包上限（丢掉的包也占额度）")
    drops: Dict[str, List[int]] = Field(
        default_factory=dict,
        description="各端本轮要丢的包序号（按本轮发包顺序 0..budget-1）",
    )


class SenderEngine:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.worker = UdpWorker(int(os.environ.get("SEND_BIND_PORT", "5005")))
        self.last_missing: Dict[str, List[int]] = {rid: [] for rid in RECEIVER_IDS}
        self.complete: Dict[str, bool] = {rid: False for rid in RECEIVER_IDS}
        self.initialized = False
        self.history: deque[dict] = deque(maxlen=50)
        self.receipts: List[dict] = []

    def fetch_status(self) -> Dict[str, dict]:
        out: Dict[str, dict] = {}
        for rid in RECEIVER_IDS:
            r = httpx.get(f"{RECEIVER_BASE_URLS[rid]}/status", timeout=5.0)
            r.raise_for_status()
            out[rid] = r.json()
        return out

    def send_reset(self, missing: Dict[str, List[int]]) -> None:
        for rid, miss in missing.items():
            if rid not in RECEIVER_IDS:
                raise HTTPException(400, f"未知接收端 {rid}，合法值: {list(RECEIVER_IDS)}")
            bad = [i for i in miss if not (0 <= i < K)]
            if bad:
                raise HTTPException(400, f"{rid} 含非法片号 {bad}，合法范围 0..{K - 1}")
        with self.lock:
            for rid, miss in missing.items():
                self.worker.send(
                    {"type": "reset", "target": rid, "missing": sorted(set(miss))}
                )
            time.sleep(0.4)  # 等 reset 报文经工作线程投递
            statuses = self.fetch_status()
            for rid in RECEIVER_IDS:
                expect = sorted(set(missing.get(rid, [])))
                actual = statuses[rid]["missing"]
                if actual != expect:
                    raise RuntimeError(
                        f"{rid} reset 后缺片不符: 期望 {expect} 实际 {actual}"
                    )
                self.last_missing[rid] = actual
                self.complete[rid] = statuses[rid]["complete"]
            self.initialized = True
            self.history.clear()
            self.receipts.clear()
            self.history.append(
                {"ts": round(time.time(), 3), "kind": "init", "missing": dict(missing)}
            )

    @staticmethod
    def _choose(
        missing_view: Dict[str, set[int]],
    ) -> Optional[Tuple[int, str, int, Optional[Tuple[int, int]]]]:
        """返回 (得分, 类型, 主片号, XOR 组合)；无有用候选返回 None。

        排序优先级（字典序越大越优先）：
          1) 受益端数 score
          2) 同分 XOR 优先于原片（XOR 可一包互补两端，编码收益更高；
             原片作为兜底，避免产生无法解码的挂起 XOR）
          3) 同类型取片号/组合最小，保证结果确定、可复现
        """
        best: Optional[Tuple[int, int, int, str, Optional[Tuple[int, int]]]] = None

        def consider(score: int, coding_rank: int, order_key: int,
                     kind: str, pair: Optional[Tuple[int, int]]) -> None:
            nonlocal best
            cand = (score, coding_rank, order_key, kind, pair)
            if best is None or cand[:3] > best[:3]:
                best = cand

        # 候选 A：原片（coding_rank=0，order_key=-i 使片号小者优先）
        for i in range(K):
            score = sum(1 for m in missing_view.values() if i in m)
            if score > 0:
                consider(score, 0, -i, "raw", None)

        # 候选 B：XOR(i, j)（coding_rank=1，只统计能当场解码的接收端；
        # order_key=-(i*K+j) 使组合序小者优先）
        for i in range(K):
            for j in range(i + 1, K):
                score = 0
                for m in missing_view.values():
                    if (i in m and j not in m) or (j in m and i not in m):
                        score += 1
                if score > 0:
                    consider(score, 1, -(i * K + j), "xor", (i, j))

        if best is None:
            return None
        score, _rank, _order, kind, pair = best
        if kind == "raw":
            primary = -_order
            return score, "raw", primary, None
        a, b = pair
        return score, "xor", a, pair

    def run_round(self, round_no: int, budget: int,
                  drops: Dict[str, List[int]]) -> dict:
        if not self.initialized:
            raise HTTPException(409, "尚未初始化，请先 POST /init 设置各端初始缺片")
        for rid in drops:
            if rid not in RECEIVER_IDS:
                raise HTTPException(400, f"未知接收端 {rid}，合法值: {list(RECEIVER_IDS)}")

        with self.lock:
            # 1. HTTP 权威状态打底（防止上一轮回执丢失造成视图偏差）
            statuses = self.fetch_status()
            missing_view: Dict[str, set[int]] = {
                rid: set(statuses[rid]["missing"]) for rid in RECEIVER_IDS
            }
            for rid in RECEIVER_IDS:
                self.last_missing[rid] = sorted(missing_view[rid])
                self.complete[rid] = statuses[rid]["complete"]

            # 2. 逐端下发 round_begin（含该端本轮丢包序号）
            for rid in RECEIVER_IDS:
                self.worker.send(
                    {
                        "type": "round_begin",
                        "target": rid,
                        "round": round_no,
                        "drops": sorted(set(drops.get(rid, []))),
                    }
                )
            time.sleep(0.3)

            sent: List[dict] = []
            no_useful = False

            # 3. 逐名额选发
            for seq in range(budget):
                choice = self._choose(missing_view)
                if choice is None:
                    no_useful = True
                    break
                score, kind, primary, pair = choice
                if kind == "raw":
                    msg = {
                        "type": "data",
                        "round": round_no,
                        "seq": seq,
                        "kind": "raw",
                        "index": primary,
                        "payload": FRAGMENTS[primary].hex(),
                    }
                else:
                    a, b = pair
                    msg = {
                        "type": "data",
                        "round": round_no,
                        "seq": seq,
                        "kind": "xor",
                        "indices": [a, b],
                        "payload": xor_bytes(FRAGMENTS[a], FRAGMENTS[b]).hex(),
                    }
                self.worker.send(msg)
                sent.append(
                    {
                        "seq": seq,
                        "kind": kind,
                        "index": primary if kind == "raw" else None,
                        "indices": list(pair) if pair else None,
                        "expected_benefit": score,
                    }
                )

                # 4. 等回执：实收回执即时更新视图；丢包端无回执，保持旧视图
                for rcpt in self.worker.collect(RECEIPT_WAIT_SECONDS):
                    self.receipts.append(rcpt)
                    if rcpt["round"] == round_no and rcpt["seq"] == seq:
                        rid = rcpt["receiver"]
                        missing_view[rid] = set(rcpt["missing"])
                        self.last_missing[rid] = rcpt["missing"]
                        self.complete[rid] = rcpt["complete"]

                if all(len(m) == 0 for m in missing_view.values()):
                    break

            # 5. 再收一轮尾包后，HTTP 权威汇总（丢包/回执丢失都以此为准）
            for rcpt in self.worker.collect(0.3):
                self.receipts.append(rcpt)
            final_statuses = self.fetch_status()
            still_missing: Dict[str, List[int]] = {}
            for rid in RECEIVER_IDS:
                still_missing[rid] = final_statuses[rid]["missing"]
                self.last_missing[rid] = final_statuses[rid]["missing"]
                self.complete[rid] = final_statuses[rid]["complete"]

            result = {
                "round": round_no,
                "budget": budget,
                "packets_sent": len(sent),
                "stopped_early_reason": "all_complete"
                if all(len(m) == 0 for m in still_missing.values())
                else ("no_useful_candidate" if no_useful else None),
                "sent": sent,
                "still_missing": still_missing,
                "complete": dict(self.complete),
            }
            self.history.append({"ts": round(time.time(), 3), **result})
            return result


# 模块导入即初始化（不依赖 ASGI 生命周期事件，适配多版本 uvicorn/FastAPI）
engine = SenderEngine()
app = FastAPI(title="udp-nc-sender")


@app.get("/health")
def health() -> dict:
    return {"ok": True, "mode": UDP_MODE, "initialized": engine.initialized}


@app.get("/package")
def package_info() -> dict:
    return {
        "frag_size": FRAG_SIZE,
        "frag_count": K,
        "package_digest": PACKAGE_DIGEST,
        "fragments_hex": [f.hex() for f in FRAGMENTS],
    }


@app.post("/init")
def init(body: InitBody) -> dict:
    """设置三台接收端的初始缺片并重置状态。"""
    engine.send_reset(body.missing)
    return {
        "ok": True,
        "missing": {rid: engine.last_missing[rid] for rid in RECEIVER_IDS},
        "complete": dict(engine.complete),
    }


@app.post("/round")
def round_send(body: RoundBody) -> dict:
    """执行一轮：按 budget 逐包选发，drops 指定各端丢掉的包序号。"""
    return engine.run_round(body.round, body.budget, body.drops)


@app.get("/state")
def state() -> dict:
    return {
        "initialized": engine.initialized,
        "mode": UDP_MODE,
        "last_missing": {rid: engine.last_missing[rid] for rid in RECEIVER_IDS},
        "complete": dict(engine.complete),
        "receipts": list(engine.receipts),
        "history": list(engine.history),
    }
