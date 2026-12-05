# 本地实测输出（python3 tests/run_local_test.py）

- 运行时间(UTC): 2026-12-05 20:56:38
- 模式: 4 个本地 uvicorn 进程，UDP unicast（与 compose 仅传输模式不同，编解码逻辑一致）
- 结果: 17 项断言全部通过，退出码 0

```
== 4 个服务全部就绪 ==

[PASS] 内置包 8 个等长分片(64B) -- digest=0769debc4c016f4b...

--- 场景1：一包 XOR 同时补 r1、r2 ---
{
  "round": 1,
  "budget": 2,
  "packets_sent": 1,
  "stopped_early_reason": "all_complete",
  "sent": [
    {
      "seq": 0,
      "kind": "xor",
      "index": null,
      "indices": [
        0,
        3
      ],
      "expected_benefit": 2
    }
  ],
  "still_missing": {
    "r1": [],
    "r2": [],
    "r3": []
  },
  "complete": {
    "r1": true,
    "r2": true,
    "r3": true
  }
}
[PASS] 场景1 只发 1 包即补齐 -- packets_sent=1
[PASS] 场景1 发出的是 XOR(3,?) -- {'seq': 0, 'kind': 'xor', 'index': None, 'indices': [0, 3], 'expected_benefit': 2}
[PASS] 场景1 一包受益 2 端
[PASS] 场景1 全部收齐且摘要吻合

--- 场景2：r1 丢掉本轮唯一包（占额度），下一轮续补 ---
{
  "round": 1,
  "budget": 1,
  "packets_sent": 1,
  "stopped_early_reason": null,
  "sent": [
    {
      "seq": 0,
      "kind": "xor",
      "index": null,
      "indices": [
        0,
        5
      ],
      "expected_benefit": 1
    }
  ],
  "still_missing": {
    "r1": [
      5
    ],
    "r2": [],
    "r3": []
  },
  "complete": {
    "r1": false,
    "r2": true,
    "r3": true
  }
}
[PASS] 场景2 丢掉的包仍占额度（发1包）
[PASS] 场景2 r1 轮后仍缺 5 号片
{
  "round": 2,
  "budget": 1,
  "packets_sent": 1,
  "stopped_early_reason": "all_complete",
  "sent": [
    {
      "seq": 0,
      "kind": "xor",
      "index": null,
      "indices": [
        0,
        5
      ],
      "expected_benefit": 1
    }
  ],
  "still_missing": {
    "r1": [],
    "r2": [],
    "r3": []
  },
  "complete": {
    "r1": true,
    "r2": true,
    "r3": true
  }
}
[PASS] 场景2 续补成功 r1 收齐
[PASS] 场景2 续补用 XOR(0,5) 解出缺片 -- {'seq': 0, 'kind': 'xor', 'index': None, 'indices': [0, 5], 'expected_benefit': 1}
[PASS] 场景2 r1 摘要校验吻合

--- 场景2b：单端缺片时 XOR/原片均受益1端，验证 r3 全缺场景的原片兜底 ---
[PASS] 场景2b 丢包占额度，r3 仍缺 7 号片
[PASS] 场景2b 续补后 r3 收齐且摘要吻合 -- {'seq': 0, 'kind': 'xor', 'index': None, 'indices': [0, 7], 'expected_benefit': 1}

--- 场景3：XOR 连丢两轮，第三轮成功 ---
{
  "round": 1,
  "budget": 1,
  "packets_sent": 1,
  "stopped_early_reason": null,
  "sent": [
    {
      "seq": 0,
      "kind": "xor",
      "index": null,
      "indices": [
        0,
        2
      ],
      "expected_benefit": 2
    }
  ],
  "still_missing": {
    "r1": [
      2
    ],
    "r2": [
      2
    ],
    "r3": []
  },
  "complete": {
    "r1": false,
    "r2": false,
    "r3": true
  }
}
[PASS] 场景3 第一轮 XOR 被两端丢弃
{
  "round": 2,
  "budget": 1,
  "packets_sent": 1,
  "stopped_early_reason": null,
  "sent": [
    {
      "seq": 0,
      "kind": "xor",
      "index": null,
      "indices": [
        0,
        2
      ],
      "expected_benefit": 2
    }
  ],
  "still_missing": {
    "r1": [
      2
    ],
    "r2": [
      2
    ],
    "r3": []
  },
  "complete": {
    "r1": false,
    "r2": false,
    "r3": true
  }
}
[PASS] 场景3 第二轮补发 XOR 再丢，仍缺 2 号片
{
  "round": 3,
  "budget": 1,
  "packets_sent": 1,
  "stopped_early_reason": "all_complete",
  "sent": [
    {
      "seq": 0,
      "kind": "xor",
      "index": null,
      "indices": [
        0,
        2
      ],
      "expected_benefit": 2
    }
  ],
  "still_missing": {
    "r1": [],
    "r2": [],
    "r3": []
  },
  "complete": {
    "r1": true,
    "r2": true,
    "r3": true
  }
}
[PASS] 场景3 第三轮续补成功，两端收齐且摘要吻合

--- 场景4：注入挂起 XOR(2,3)，原片到达后级联解码并通过摘要校验 ---
[PASS] 场景4 两片皆缺时 XOR 被挂起（两端各 1 个 pending）
{
  "round": 2,
  "budget": 2,
  "packets_sent": 1,
  "stopped_early_reason": "all_complete",
  "sent": [
    {
      "seq": 0,
      "kind": "xor",
      "index": null,
      "indices": [
        0,
        2
      ],
      "expected_benefit": 2
    }
  ],
  "still_missing": {
    "r1": [],
    "r2": [],
    "r3": []
  },
  "complete": {
    "r1": true,
    "r2": true,
    "r3": true
  }
}
[PASS] 场景4 片2补齐后挂起 XOR 级联解出片3，两端收齐且摘要吻合

--- 收端事件抽样（r1 场景4 全过程） ---
  {'ts': 1796504168.6, 'kind': 'reset', 'missing': [3]}
  {'ts': 1796504169.302, 'kind': 'round_begin', 'round': 1, 'drops': []}
  {'ts': 1796504169.603, 'kind': 'xor_recv', 'round': 1, 'seq': 0, 'indices': [0, 3], 'gained': [3]}
  {'ts': 1796504169.603, 'kind': 'xor', 'round': 1, 'seq': 0, 'gained': [3], 'missing': [], 'complete': True}
  {'ts': 1796504170.806, 'kind': 'reset', 'missing': [5]}
  {'ts': 1796504171.508, 'kind': 'round_begin', 'round': 1, 'drops': [0]}
  {'ts': 1796504171.808, 'kind': 'dropped', 'round': 1, 'seq': 0}
  {'ts': 1796504173.112, 'kind': 'round_begin', 'round': 2, 'drops': []}
  {'ts': 1796504173.413, 'kind': 'xor_recv', 'round': 2, 'seq': 0, 'indices': [0, 5], 'gained': [5]}
  {'ts': 1796504173.413, 'kind': 'xor', 'round': 2, 'seq': 0, 'gained': [5], 'missing': [], 'complete': True}
  {'ts': 1796504174.716, 'kind': 'reset', 'missing': []}
  {'ts': 1796504175.317, 'kind': 'round_begin', 'round': 1, 'drops': []}
  {'ts': 1796504175.618, 'kind': 'xor_recv', 'round': 1, 'seq': 0, 'indices': [0, 7], 'gained': []}
  {'ts': 1796504175.618, 'kind': 'xor', 'round': 1, 'seq': 0, 'gained': [], 'missing': [], 'complete': True}
  {'ts': 1796504177.022, 'kind': 'round_begin', 'round': 2, 'drops': []}
  {'ts': 1796504177.323, 'kind': 'xor_recv', 'round': 2, 'seq': 0, 'indices': [0, 7], 'gained': []}
  {'ts': 1796504177.323, 'kind': 'xor', 'round': 2, 'seq': 0, 'gained': [], 'missing': [], 'complete': True}
  {'ts': 1796504178.526, 'kind': 'reset', 'missing': [2]}
  {'ts': 1796504179.227, 'kind': 'round_begin', 'round': 1, 'drops': [0]}
  {'ts': 1796504179.528, 'kind': 'dropped', 'round': 1, 'seq': 0}
  {'ts': 1796504180.835, 'kind': 'round_begin', 'round': 2, 'drops': [0]}
  {'ts': 1796504181.135, 'kind': 'dropped', 'round': 2, 'seq': 0}
  {'ts': 1796504182.438, 'kind': 'round_begin', 'round': 3, 'drops': []}
  {'ts': 1796504182.739, 'kind': 'xor_recv', 'round': 3, 'seq': 0, 'indices': [0, 2], 'gained': [2]}
  {'ts': 1796504182.739, 'kind': 'xor', 'round': 3, 'seq': 0, 'gained': [2], 'missing': [], 'complete': True}
  {'ts': 1796504184.142, 'kind': 'reset', 'missing': [2, 3]}
  {'ts': 1796504184.569, 'kind': 'xor_recv', 'round': 1, 'seq': 0, 'indices': [2, 3], 'gained': []}
  {'ts': 1796504184.569, 'kind': 'xor', 'round': 1, 'seq': 0, 'gained': [], 'missing': [2, 3], 'complete': False}
  {'ts': 1796504185.271, 'kind': 'round_begin', 'round': 2, 'drops': []}
  {'ts': 1796504185.571, 'kind': 'xor_recv', 'round': 2, 'seq': 0, 'indices': [0, 2], 'gained': [2, 3]}
  {'ts': 1796504185.571, 'kind': 'xor', 'round': 2, 'seq': 0, 'gained': [2, 3], 'missing': [], 'complete': True}

==== 总计 17 项，通过 17，失败 0 ====
```
