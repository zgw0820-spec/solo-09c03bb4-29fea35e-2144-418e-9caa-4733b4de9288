# MPI_Ibarrier / MPI_Wait 调用计划卡点演练服务

MPI 作业上线前，用本服务读入**通信组成员表**和**每个 rank 的调用顺序文件**，
按 MPI 非阻塞语义做一次离线演练，定位计划第一次无法再推进时：

- 卡在哪个 rank 的**哪一文件行**、哪个**通信组**、哪个**轮次**；
- **互等分量**（等待图上节点数 ≥2 的强连通分量，每个只报一次，标注是否跨组；
  简单环按环路顺序，分叉分量列齐彼此可达的 rank 与分量内全部真实等待边）；
- 已经执行完自身计划、却缺席该轮发起的成员；
- 以及**实际读取的调用条数** `calls_read`。

## 语义模型

| 规则 | 实现方式 |
| --- | --- |
| 句柄只在本 rank 内有效 | 每个 rank 独立维护 `handle -> (group, round)` 表；同名句柄在不同 rank 互不影响；跨 rank 引用直接 422 |
| 同组按各成员发起次序配对 | rank 对组 `G` 第 *k* 次发起 `IBARRIER`，即与其他成员对 `G` 的第 *k* 次发起同属第 *k* 轮，与全局到达顺序无关 |
| 发起后可继续执行 | `IBARRIER` 不阻塞，rank 一路执行到下一条 `WAIT` 或计划结束 |
| 等待句柄须等齐同轮成员 | 某轮 `G` 的全部组成员都已发起时，该轮 barrier 完成，所有等待它的 `WAIT` 同时唤醒 |
| 推进到无法再走 | 主循环“发起 → 完成判定 → 唤醒”一轮无任何进展即停止；仍有 rank 在等待即为 `deadlock` |
| 互等分量只报一次 | 等待图上节点数 ≥2 的强连通分量每个只报告一次：列齐彼此可达的全部 rank 与分量内真实等待边；简单环按环路顺序回包，分叉分量（同一 rank 有多条等待边）按名字排序列出节点与全部边 |
| 上千 rank 无环链 | SCC 采用显式栈迭代算法（非递归），无环等待链不产生互等分量，卡点仍由 `blocked` / `wait_for_edges` / `absent_finished` 报全，不会触发递归深度错误 |

## 文件格式

成员表 `groups.txt`（`#` 起始为注释）：

```text
G0: r0, r1
G1: r1, r2
```

每个 rank 一个文件，文件名必须是 `rank_<id>.txt`：

```text
IBARRIER G0 h0     # 别名 MPI_Ibarrier；参数：通信组、本 rank 内的句柄名
WAIT h0            # 别名 MPI_Wait；参数：先前发起得到的句柄
```

物理行号从 1 开始，报告中的 `line` 即 `WAIT` 在该文件中的物理行号；
空行和纯注释行不计入调用条数。

## 用 Docker Compose 启动

```bash
docker compose up --build
# 服务监听 http://localhost:8000 ，样例数据挂在容器 /data/samples
curl http://localhost:8000/health
```

容器内置健康检查；`./samples` 以只读方式挂载到 `/data/samples`，
目录入口只能访问环境变量 `MPI_DATA_ROOT`（默认 `/data`）下的路径，越界访问返回 400。

## API

| 方法/路径 | 入口形式 |
| --- | --- |
| `POST /api/analyze` | JSON：直接提交成员表与各 rank 调用数组（数组下标即行号） |
| `POST /api/analyze/files` | multipart：上传 `groups.txt` 与若干 `rank_<id>.txt` |
| `POST /api/analyze/dir` | 表单 `path=<子目录>`：读取 `MPI_DATA_ROOT` 下目录中的文件 |
| `GET /health` | 健康检查 |

交互式文档：`http://localhost:8000/docs`。

### 样例 1：正常推进（completed）

```bash
curl -s -X POST http://localhost:8000/api/analyze/dir -F path=samples/normal
```

实测响应（节选）：

```json
{
  "status": "completed",
  "calls_read": 8,
  "blocked": [],
  "cycles": [],
  "absent_finished": []
}
```

等价 JSON 调用：

```bash
curl -s -X POST http://localhost:8000/api/analyze \
  -H 'Content-Type: application/json' \
  -d '{"groups": {"G0": ["r0", "r1"]},
       "plans": {
         "r0": [{"type": "IBARRIER", "group": "G0", "handle": "h0"},
                {"type": "WAIT", "handle": "h0"}],
         "r1": [{"type": "MPI_Ibarrier", "group": "G0", "handle": "h0"},
                {"type": "MPI_Wait", "handle": "h0"}]}}'
```

### 样例 2：跨组互等环（deadlock）

三个组 `G0(r0,r1)`、`G1(r1,r2)`、`G2(r2,r0)`，每个 rank 发起一轮后等待下一个人，
形成 `r0 -> r1 -> r2 -> r0` 的跨组环。

```bash
curl -s -X POST http://localhost:8000/api/analyze/files \
  -F groups_file=@samples/cross-group/groups.txt \
  -F rank_files=@samples/cross-group/rank_r0.txt \
  -F rank_files=@samples/cross-group/rank_r1.txt \
  -F rank_files=@samples/cross-group/rank_r2.txt
```

实测响应（节选，完整字段见 `samples/` 与 `scripts/selfcheck.py` 输出）：

```json
{
  "status": "deadlock",
  "calls_read": 12,
  "blocked": [
    {"rank": "r0", "line": 3, "handle": "h0", "group": "G0", "round": 1,
     "missing_members": ["r1"], "missing_waiting": ["r1"], "missing_finished": []},
    {"rank": "r1", "line": 3, "handle": "h0", "group": "G1", "round": 1,
     "missing_members": ["r2"], "missing_waiting": ["r2"], "missing_finished": []},
    {"rank": "r2", "line": 3, "handle": "h0", "group": "G2", "round": 1,
     "missing_members": ["r0"], "missing_waiting": ["r0"], "missing_finished": []}
  ],
  "cycles": [{
    "nodes": ["r0", "r1", "r2"],
    "edges": [
      {"from_rank": "r0", "to_rank": "r1", "group": "G0", "round": 1},
      {"from_rank": "r1", "to_rank": "r2", "group": "G1", "round": 1},
      {"from_rank": "r2", "to_rank": "r0", "group": "G2", "round": 1}
    ],
    "cross_group": true
  }],
  "absent_finished": []
}
```

### 样例 3：遗漏发起（deadlock，无环）

`G0(r0,r1)`，r1 计划为空：它一启动就“执行完计划”，永远不会发起第 1 轮，
r0 在第 2 行 `WAIT h0` 永久等待。

```bash
curl -s -X POST http://localhost:8000/api/analyze/dir -F path=samples/missing-initiator
```

实测响应（节选）：

```json
{
  "status": "deadlock",
  "calls_read": 2,
  "blocked": [{
    "rank": "r0", "line": 2, "handle": "h0", "group": "G0", "round": 1,
    "missing_members": ["r1"], "missing_waiting": [], "missing_finished": ["r1"]
  }],
  "cycles": [],
  "absent_finished": [{"group": "G0", "round": 1, "members": ["r1"]}]
}
```

### 样例 4：分叉互等（deadlock，单个互等分量但不是简单环）

四个 rank 各自卡在一个 barrier 上，等待边为
`r0->r1`、`r1->r2`、`r2->r0`、`r2->r3`、`r3->r1`：四者互相可达，同属一个
互等分量，但 `r2` 同时等 `r0` 和 `r3`，分量内有 5 条边、不是简单环。
旧版沿单条贪心路径拼环，会漏掉真实等待边/rank，甚至因闭环边不存在而抛错（HTTP 500）；
现在每个分量只报一次，节点与分量内全部真实等待边列齐，每条边注明组与轮次。

```bash
curl -s -X POST http://localhost:8000/api/analyze/dir -F path=samples/forked-scc
```

实测响应（节选）：

```json
{
  "status": "deadlock",
  "calls_read": 8,
  "blocked": [
    {"rank": "r0", "line": 3, "group": "G01",  "round": 1, "missing_waiting": ["r1"]},
    {"rank": "r1", "line": 3, "group": "G12",  "round": 1, "missing_waiting": ["r2"]},
    {"rank": "r2", "line": 4, "group": "G023", "round": 1, "missing_waiting": ["r0", "r3"]},
    {"rank": "r3", "line": 3, "group": "G13",  "round": 1, "missing_waiting": ["r1"]}
  ],
  "cycles": [{
    "nodes": ["r0", "r1", "r2", "r3"],
    "edges": [
      {"from_rank": "r0", "to_rank": "r1", "group": "G01",  "round": 1},
      {"from_rank": "r1", "to_rank": "r2", "group": "G12",  "round": 1},
      {"from_rank": "r2", "to_rank": "r0", "group": "G023", "round": 1},
      {"from_rank": "r2", "to_rank": "r3", "group": "G023", "round": 1},
      {"from_rank": "r3", "to_rank": "r1", "group": "G13",  "round": 1}
    ],
    "cross_group": true
  }],
  "absent_finished": []
}
```

### 样例 5：上千 rank 无环等待链（deadlock，互等列表为空）

`r0 -> r1 -> ... -> r{N-2}` 串成无环等待链，末位 `r{N-1}` 为空计划、执行完即结束，
成为链尾锚点。没有强连通分量，`cycles` 为空，但 `blocked` 报全 N-1 个卡点、
`wait_for_edges` 报全链上每条等待边，链尾缺席进入 `absent_finished`。
请求体由 `scripts/gen_long_chain.py` 生成（默认 1000 个 rank）：

```bash
python3 -I scripts/gen_long_chain.py --ranks 1000 \
  | curl -s -X POST http://localhost:8000/api/analyze \
      -H 'Content-Type: application/json' --data-binary @-
```

实测响应（汇总，1000 rank）：

```json
{
  "status": "deadlock",
  "calls_read": 1998,
  "blocked_count": 999,
  "wait_edges": 998,
  "cycles": [],
  "absent_finished": [{"group": "G998", "round": 1, "members": ["r999"]}]
}
```

`scripts/example_requests.sh` 依次请求以上全部五个场景；
`gen_long_chain.py --out-dir 目录` 还能把长链写成 `groups.txt` / `rank_*.txt`，
配合 `/api/analyze/files` 或 `/api/analyze/dir` 使用。

输入错误（未知组、非组成员发起、重复/未定义句柄、非法调用等）返回
`HTTP 422`，并在 `detail` 中带 `rank` 与物理 `line`，例如：

```json
{"detail": {"error": "WAIT 引用了本 rank 未定义的句柄 'ghost'",
             "source": "json rank r0", "rank": "r0", "line": 1}}
```

## 响应字段说明

| 字段 | 含义 |
| --- | --- |
| `status` | `completed`（全部 rank 跑完）或 `deadlock`（存在无法推进的 WAIT） |
| `calls_read` | 实际读取并解析的调用条数（IBARRIER+WAIT，空行/注释不计） |
| `blocked[]` | 每个卡住的 rank：文件行 `line`、句柄、组 `group`、轮次 `round`、缺席成员及其分类 |
| `wait_for_edges[]` | 等待图边：等待者 -> 同样在等待中的缺席成员，边带等待者所在组/轮次与被等者当前卡点 |
| `cycles[]` | 互等分量（迭代 Tarjan SCC，节点数 ≥2），每个分量只报一次：简单环按环路顺序，分叉分量列齐分量内全部真实等待边；`cross_group=true` 表示分量涉及多个通信组 |
| `absent_finished[]` | 已执行完自身计划却缺席某轮发起的成员，按组/轮次聚合 |
| `barriers[]` | 每个已发起轮次的发起人、成员名单与是否完成 |
| `ranks[]` | 每个 rank 的调用总数、已执行条数、状态与卡点信息 |

## 本地开发与自测（无 Docker 时）

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt   # 若系统缺 pip，可先用 get-pip.py 引导
.venv/bin/python -m pytest tests/ -v             # 15 个用例：引擎 + 三种 API 入口 + 错误路径 + 分叉互等/长链
.venv/bin/python scripts/selfcheck.py            # 不依赖 pytest，直接演练 samples/ 四个场景
MPI_DATA_ROOT=. .venv/bin/python -m uvicorn app.main:app --port 8000
# 此时目录入口的 path 与容器内一致，使用 samples/normal、samples/forked-scc 等
```

## 目录结构

```text
app/engine.py        纯 Python 演练引擎（解析、推进、迭代 Tarjan 互等分量、报告）
app/main.py          FastAPI：JSON / multipart / 数据目录三个入口
samples/             normal / cross-group / missing-initiator / forked-scc 场景样例
tests/               pytest 自测（15 用例）
scripts/selfcheck.py 独立自检脚本
scripts/gen_long_chain.py 生成 N 个 rank 的无环等待链压测数据（JSON 或目录）
Dockerfile, docker-compose.yml, requirements*.txt
```
