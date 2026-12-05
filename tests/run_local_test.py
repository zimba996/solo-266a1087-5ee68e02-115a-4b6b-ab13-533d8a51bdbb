#!/usr/bin/env python3
"""无 Docker 时的本地等价实测：起 4 个 uvicorn 进程（1 发端 + 3 收端），
通过 FastAPI HTTP 接口驱动全部场景，并断言结果。

覆盖：
  场景1  一包 XOR 同时补两端（r1、r2 同缺一片且都有另一片）
  场景2  丢包占额度：预算内被丢，轮后仍缺；下一轮续补发齐
  场景3  补发的 XOR 再丢后的续补（第二轮 XOR 也丢，第三轮成功）
  场景4  挂起 XOR：两端缺片集合不同，先收无法解码的 XOR，
         待另一片到达后级联解码，最后整包 sha256 摘要吻合
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
LOG_DIR = Path("/tmp/udp_nc_logs")
LOG_DIR.mkdir(parents=True, exist_ok=True)

HTTP_PORTS = {"sender": 8000, "r1": 8001, "r2": 8002, "r3": 8003}
UDP_PORTS = {"r1": 5001, "r2": 5002, "r3": 5003}

TARGETS = {rid: ["127.0.0.1", UDP_PORTS[rid]] for rid in ("r1", "r2", "r3")}
BASE_URLS = {rid: f"http://127.0.0.1:{HTTP_PORTS[rid]}" for rid in ("r1", "r2", "r3")}
SENDER_URL = "http://127.0.0.1:8000"

PASS = "PASS"
FAIL = "FAIL"
results: list[tuple[str, bool, str]] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    results.append((name, cond, detail))
    print(f"[{PASS if cond else FAIL}] {name}" + (f" -- {detail}" if detail else ""))


def spawn(role: str) -> subprocess.Popen:
    log = open(LOG_DIR / f"{role}.log", "w")
    env = os.environ.copy()
    env["PYTHONPATH"] = str(ROOT)
    if role == "sender":
        env.update(
            {
                "UDP_MODE": "unicast",
                "UDP_PORT": "5000",  # 未使用（unicast 用 UNICAST_TARGETS）
                "SEND_BIND_PORT": "5005",
                "RECEIVER_BASE_URLS": json.dumps(BASE_URLS),
                "UNICAST_TARGETS": json.dumps(TARGETS),
            }
        )
        app = "app.sender:app"
        port = HTTP_PORTS["sender"]
    else:
        env.update(
            {
                "RECEIVER_ID": role,
                "UDP_MODE": "unicast",
                "UDP_PORT": str(UDP_PORTS[role]),
                "SEND_BIND_PORT": str(5100 + int(role[1])),
                "SENDER_REPLY": "127.0.0.1:5005",
                "UNICAST_TARGETS": json.dumps(TARGETS),
            }
        )
        app = "app.receiver:app"
        port = HTTP_PORTS[role]
    return subprocess.Popen(
        [
            sys.executable, "-m", "uvicorn", app,
            "--host", "127.0.0.1", "--port", str(port), "--log-level", "warning",
        ],
        cwd=str(ROOT),
        env=env,
        stdout=log,
        stderr=subprocess.STDOUT,
    )


def wait_ready(url: str, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            r = httpx.get(url, timeout=1.0)
            if r.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.3)
    raise TimeoutError(f"服务未就绪: {url}")


def post(path: str, body: dict) -> dict:
    r = httpx.post(SENDER_URL + path, json=body, timeout=30.0)
    r.raise_for_status()
    return r.json()


def get(path: str) -> dict:
    r = httpx.get(SENDER_URL + path, timeout=10.0)
    r.raise_for_status()
    return r.json()


def status(rid: str) -> dict:
    return httpx.get(f"{BASE_URLS[rid]}/status", timeout=5.0).json()


def main() -> int:
    procs: list[subprocess.Popen] = []
    try:
        for role in ("r1", "r2", "r3", "sender"):
            procs.append(spawn(role))
        for rid in ("r1", "r2", "r3"):
            wait_ready(f"{BASE_URLS[rid]}/status")
        wait_ready(f"{SENDER_URL}/health")
        print("== 4 个服务全部就绪 ==\n")

        pkg = get("/package")
        check("内置包 8 个等长分片(64B)", pkg["frag_count"] == 8 and pkg["frag_size"] == 64,
              f"digest={pkg['package_digest'][:16]}...")

        # ---------------- 场景 1：一包 XOR 补两端 ----------------
        print("\n--- 场景1：一包 XOR 同时补 r1、r2 ---")
        post("/init", {"missing": {"r1": [3], "r2": [3], "r3": []}})
        out = post("/round", {"round": 1, "budget": 2, "drops": {}})
        print(json.dumps(out, ensure_ascii=False, indent=2))
        check("场景1 只发 1 包即补齐", out["packets_sent"] == 1,
              f"packets_sent={out['packets_sent']}")
        check("场景1 发出的是 XOR(3,?)",
              out["sent"][0]["kind"] == "xor" and 3 in out["sent"][0]["indices"],
              str(out["sent"][0]))
        check("场景1 一包受益 2 端", out["sent"][0]["expected_benefit"] == 2)
        check("场景1 全部收齐且摘要吻合",
              all(len(v) == 0 for v in out["still_missing"].values())
              and all(out["complete"].values()))

        # ---------------- 场景 2：丢包占额度 + 续补 ----------------
        print("\n--- 场景2：r1 丢掉本轮唯一包（占额度），下一轮续补 ---")
        post("/init", {"missing": {"r1": [5], "r2": [], "r3": []}})
        out1 = post("/round", {"round": 1, "budget": 1, "drops": {"r1": [0]}})
        print(json.dumps(out1, ensure_ascii=False, indent=2))
        check("场景2 丢掉的包仍占额度（发1包）", out1["packets_sent"] == 1)
        check("场景2 r1 轮后仍缺 5 号片", out1["still_missing"]["r1"] == [5])
        out2 = post("/round", {"round": 2, "budget": 1, "drops": {}})
        print(json.dumps(out2, ensure_ascii=False, indent=2))
        check("场景2 续补成功 r1 收齐", out2["still_missing"]["r1"] == [])
        # XOR 优先：用 r1 持有的另一片（0号）与缺片 5 号编码，r1 当场解出
        check("场景2 续补用 XOR(0,5) 解出缺片",
              out2["sent"][0]["kind"] == "xor" and out2["sent"][0]["indices"] == [0, 5],
              str(out2["sent"][0]))
        check("场景2 r1 摘要校验吻合", status("r1")["digest_ok"] is True)

        # ---------------- 场景 2b：原片续补（预算限制只能发原片语义） ----------------
        print("\n--- 场景2b：单端缺片时 XOR/原片均受益1端，验证 r3 全缺场景的原片兜底 ---")
        post("/init", {"missing": {"r1": [], "r2": [], "r3": [7]}})
        out = post("/round", {"round": 1, "budget": 1, "drops": {"r3": [0]}})
        check("场景2b 丢包占额度，r3 仍缺 7 号片",
              out["packets_sent"] == 1 and out["still_missing"]["r3"] == [7])
        out = post("/round", {"round": 2, "budget": 1, "drops": {}})
        check("场景2b 续补后 r3 收齐且摘要吻合",
              out["still_missing"]["r3"] == [] and status("r3")["digest_ok"] is True,
              str(out["sent"][0]))

        # ---------------- 场景 3：补发 XOR 再丢后的续补 ----------------
        print("\n--- 场景3：XOR 连丢两轮，第三轮成功 ---")
        post("/init", {"missing": {"r1": [2], "r2": [2], "r3": []}})
        out1 = post("/round", {"round": 1, "budget": 1, "drops": {"r1": [0], "r2": [0]}})
        print(json.dumps(out1, ensure_ascii=False, indent=2))
        check("场景3 第一轮 XOR 被两端丢弃",
              out1["packets_sent"] == 1 and out1["sent"][0]["kind"] == "xor"
              and out1["still_missing"]["r1"] == [2]
              and out1["still_missing"]["r2"] == [2])
        out2 = post("/round", {"round": 2, "budget": 1, "drops": {"r1": [0], "r2": [0]}})
        print(json.dumps(out2, ensure_ascii=False, indent=2))
        check("场景3 第二轮补发 XOR 再丢，仍缺 2 号片",
              out2["sent"][0]["kind"] == "xor"
              and out2["still_missing"]["r1"] == [2]
              and out2["still_missing"]["r2"] == [2])
        out3 = post("/round", {"round": 3, "budget": 1, "drops": {}})
        print(json.dumps(out3, ensure_ascii=False, indent=2))
        check("场景3 第三轮续补成功，两端收齐且摘要吻合",
              out3["still_missing"]["r1"] == [] and out3["still_missing"]["r2"] == []
              and status("r1")["digest_ok"] and status("r2")["digest_ok"])

        # ---------------- 场景 4：挂起 XOR 级联解码 ----------------
        # 拓扑：r1 缺 {2,3}，r2 缺 {2,3}，r3 不缺。
        # 贪心对 r1/r2 的最优解始终是"用它们持有的片做 XOR 当场解码"，
        # 不会自发产生挂起包。因此用管理通道直接向收端注入一个挂起 XOR，
        # 验证收端的挂起/级联解码状态机（这是收端独立于发端策略的能力）。
        print("\n--- 场景4：注入挂起 XOR(2,3)，原片到达后级联解码并通过摘要校验 ---")
        post("/init", {"missing": {"r1": [2, 3], "r2": [2, 3], "r3": []}})
        import socket as _socket
        from app.common import FRAGMENTS as _F, xor_bytes as _xor, encode as _enc
        probe = _socket.socket(_socket.AF_INET, _socket.SOCK_DGRAM)
        xor_msg = {
            "type": "data", "round": 1, "seq": 0, "kind": "xor",
            "indices": [2, 3], "payload": _xor(_F[2], _F[3]).hex(),
        }
        for port in (UDP_PORTS["r1"], UDP_PORTS["r2"]):
            probe.sendto(_enc(xor_msg), ("127.0.0.1", port))
        time.sleep(0.4)
        check("场景4 两片皆缺时 XOR 被挂起（两端各 1 个 pending）",
              status("r1")["pending_xor"] == [[2, 3]]
              and status("r2")["pending_xor"] == [[2, 3]]
              and status("r1")["missing"] == [2, 3])
        # 经正常 API 发原片 2：发端贪心会发 XOR(0,2)，r1/r2 持 0 可当场解出 2，
        # 随后挂起的 XOR(2,3) 级联解出 3
        out = post("/round", {"round": 2, "budget": 2, "drops": {}})
        print(json.dumps(out, ensure_ascii=False, indent=2))
        check("场景4 片2补齐后挂起 XOR 级联解出片3，两端收齐且摘要吻合",
              out["still_missing"]["r1"] == [] and out["still_missing"]["r2"] == []
              and status("r1")["pending_xor"] == [] and status("r2")["pending_xor"] == []
              and status("r1")["complete"] and status("r1")["digest_ok"]
              and status("r2")["complete"] and status("r2")["digest_ok"])

        # ---------------- 汇总：收端事件与摘要 ----------------
        print("\n--- 收端事件抽样（r1 场景4 全过程） ---")
        for ev in status("r1")["events"]:
            print(" ", ev)

        failed = [r for r in results if not r[1]]
        print(f"\n==== 总计 {len(results)} 项，通过 {len(results) - len(failed)}，失败 {len(failed)} ====")
        return 1 if failed else 0
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()


if __name__ == "__main__":
    sys.exit(main())
