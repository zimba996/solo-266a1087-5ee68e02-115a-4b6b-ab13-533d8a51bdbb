# UDP 网络编码补发联调（FastAPI）

网管向门店终端组播更新包时，希望用尽量少的包补齐各端缺片。本项目用 FastAPI +
UDP 做本地联调：内置一个等长分片的更新包和三台接收端，发端根据**实收回执**
在「原片」和「两片 XOR」之间贪心选发，**一个包可以同时补不同接收端的不同缺片**；
收端凭本机已有的另一片解码，整包 sha256 摘要吻合才确认收齐。

## 1. 目录结构

```
app/
  common.py    内置更新包、等长分片、XOR、UDP 报文协议与套接字工具
  receiver.py  接收端：UDP 收片状态机 + FastAPI 状态/管理接口
  sender.py    发端：FastAPI 控制面 + 独立 UDP 工作线程 + 回执驱动贪心选片
tests/
  run_local_test.py  无 Docker 时的本地多进程等价实测（4 个 uvicorn，17 项断言）
scripts/
  demo.sh       针对 compose 部署的可运行 curl API 示例
  local_dev.sh  本机裸跑 4 个服务的启停脚本（unicast 模式）
Dockerfile
docker-compose.yml
requirements.txt
```

## 2. 内置更新包与分片

- 确定性载荷 500 字节（`byte = (i*31+7) & 0xff`），按 **64 字节等长分片**，
  最后一片补零，共 **K=8 片**。
- 整包摘要 `sha256(原始 500 字节)`，收端拼包后截取前 500 字节再比对，
  避免补零干扰摘要。
- 摘要与分片可通过 `GET /package` 获取。

## 3. 报文协议（UDP，UTF-8 JSON，二进制用 hex）

| 报文 | 方向 | 关键字段 | 说明 |
| --- | --- | --- | --- |
| `reset` | 发端→收端（带 target） | `missing[]` | 重置收端并设置初始缺片 |
| `round_begin` | 发端→收端（带 target） | `round`、`drops[]` | 宣布轮次及该端本轮要丢的包序号 |
| `data` | 发端→收端 | `seq`、`kind=raw/xor`、`index/indices`、`payload` | 原片或两片 XOR |
| `receipt` | 收端→发端（单播） | `receiver`、`round`、`seq`、`missing[]`、`complete`、`digest_ok` | 实收回执，带当前缺片表 |

- 收端在 `round_begin` 登记丢包序号；命中序号的 `data` 直接丢弃且**不回回执**，
  但该包照样占用发端本轮发包额度。
- 收端收到 XOR：持有其中一片就当场 XOR 解出另一片；两片都缺则挂起到
  `pending`，以后任一片到达时级联解码（可链式解出多片）。
- 只有 8 片齐全且摘要吻合，收端才置 `complete=true`。

## 4. 发端选片策略

每个发包名额执行一次贪心：

1. 枚举全部原片候选 `raw(i)` 与全部两两组合 `xor(i,j)`；
2. 对每个候选统计**受益端数**——
   - 原片：缺该片的端数；
   - XOR：恰缺两片中的一片、且持有另一片（可当场解码）的端数；
3. 受益端数最高者胜；同分 XOR 优先（一包互补多端），原片兜底；
   再同分取片号/组合最小，结果确定可复现；
4. 发出后在 0.8s 窗口内收集回执，用回执里的缺片表即时更新视图再选下一包；
   丢包端没有回执，视图保持不变；
5. 一轮结束再用各收端 `GET /status` 做权威汇总（回执丢失也不影响最终结果），
   接口返回本轮实际发包数、每包内容与受益端数、各端仍缺片号。

## 5. Docker Compose 启动

```bash
docker compose up --build
# 发端 HTTP: http://127.0.0.1:8000  （收端分别 8001/8002/8003）
# 数据面默认组播 239.255.42.99:5000，回执单播到 sender:5005
```

若运行环境的 Docker 网络不支持组播，把 4 个服务的 `UDP_MODE` 改成
`unicast` 即可（`UNICAST_TARGETS` 已在 compose 中配好，逐播三份副本）。

跑 API 示例：

```bash
./scripts/demo.sh
```

## 6. API 一览（发端 http://127.0.0.1:8000）

| 方法/路径 | 作用 |
| --- | --- |
| `GET /health` | 健康检查、当前 UDP 模式与初始化状态 |
| `GET /package` | 分片参数、整包摘要、各片 hex |
| `POST /init` | 设置三台接收端初始缺片，body 见下 |
| `POST /round` | 执行一轮补发，返回发包数与各端仍缺片号 |
| `GET /state` | 发端保存的全部回执、缺片视图与轮次历史 |

收端另有 `GET /status`（缺片/挂起 XOR/摘要/事件流）和
`POST /admin/reset`（单端调试用）。

```bash
# 1) 初始缺片：r1、r2 都缺 3 号片，r3 不缺
curl -s -X POST localhost:8000/init -H 'Content-Type: application/json' \
  -d '{"missing":{"r1":[3],"r2":[3],"r3":[]}}'

# 2) 一轮预算 2 包、无丢包：实际 1 个 XOR 同时补齐 r1、r2
curl -s -X POST localhost:8000/round -H 'Content-Type: application/json' \
  -d '{"round":1,"budget":2,"drops":{}}'

# 3) 重新初始化后，r1 丢掉本轮序号 0 的包（丢包也占额度），下一轮续补
curl -s -X POST localhost:8000/init -H 'Content-Type: application/json' \
  -d '{"missing":{"r1":[5],"r2":[],"r3":[]}}'
curl -s -X POST localhost:8000/round -H 'Content-Type: application/json' \
  -d '{"round":2,"budget":1,"drops":{"r1":[0]}}'
curl -s -X POST localhost:8000/round -H 'Content-Type: application/json' \
  -d '{"round":3,"budget":1,"drops":{}}'
```

## 7. 本地无 Docker 实测

当前开发环境没有 Docker，实测用 4 个独立 uvicorn 进程等价完成
（unicast 模式，端口与 compose 一一对应）：

```bash
bash scripts/local_dev.sh start     # 起 1 发端 + 3 收端
python3 tests/run_local_test.py     # 自动起停服务并断言，日志在 /tmp/udp_nc_logs/
bash scripts/local_dev.sh stop
```

实测结果（最近一次运行：**17 项断言全部通过**，完整输出见
`docs/test-results.md`）：

- **场景 1 一包补两端**：r1、r2 同缺 3 号片，预算 2 包实际只发
  `XOR(0,3)` 1 包（两端都持有 0 号片），受益端数 2，两端当场解码、摘要吻合。
- **场景 2 丢包占额度 + 续补**：r1 缺 5 号片，预算 1 包且 r1 丢序号 0，
  接口返回 `packets_sent=1` 且 r1 仍缺 5；下一轮无丢包，`XOR(0,5)` 续补成功。
- **场景 3 补发 XOR 再丢后的续补**：r1、r2 同缺 2 号片，连续两轮
  `XOR(0,2)` 都被两端丢弃（各占 1 个名额、轮后仍缺 2），第三轮同内容补发成功。
- **场景 4 挂起 XOR 级联解码**：向双缺 {2,3} 的收端注入 `XOR(2,3)`，
  收端挂起；随后片 2 补齐时挂起包级联解出片 3，事件流可见
  `gained:[2,3]`，摘要校验通过。
- 另含非法片号/未知端/未初始化/`budget=0` 等参数校验，以及组播 loopback
  双端投递探针验证。

## 8. 未完成 / 已知边界

1. **未在真实 Docker 引擎上跑过**：本环境无 docker 命令，compose 文件仅做了
   YAML 结构校验；组播数据面用 loopback 探针验证过收发逻辑，容器 bridge 上的
   组播行为需在有 Docker 的环境复跑（不通时切 `UDP_MODE=unicast`）。
2. **贪心只做单包最优、非全局最优**：每步独立选受益端数最大的候选，
   不做多包联合编码规划，理论上存在次优序列；规模 K=8 下枚举成本可忽略。
3. **不可解码 XOR 不会被主动发送**：候选打分只计「当场可解码」的收益，
   挂起 XOR 路径仅由外部注入/未来策略触发，收端状态机已支持级联解码。
4. **丢包模拟是接收端静默丢弃**：不模拟链路延迟、乱序与重复包；
   回执基于 UDP 单播，发端每轮末以 HTTP `/status` 权威兜底。
5. **无鉴权与持久化**：管理接口仅适合本地联调，状态全在内存，进程重启即重置。
