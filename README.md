# Edge Image Cache — 单节点 FastAPI 镜像缓存 API

边缘节点磁盘紧张时，运维仍要拉取新容器镜像。本项目用一个 FastAPI 进程提供：

- **内置本地 OCI 镜像源**（只读 OCI Distribution v2 端点 `/v2/...`，启动时生成 6 个
  带真实 tar+gzip 层的演示镜像）；
- **按 OCI 摘要（sha256）校验并复用实际层文件**：层按摘要内容寻址，同一摘要在
  所有镜像间只存一份物理文件；
- **全局同一时间只拉一个镜像**（第二个并发拉取立即 `409 PULL_IN_PROGRESS`，
  响应里带当前 job id）；拉取在后台 job 中进行，可轮询进度；
- **拉取期间可用已缓存的完整镜像模拟 Pod 启停**（`/api/v1/pods`）；
- **批处理 Pod 可申请临时盘预留**：`POST /api/v1/pods` 支持
  `reserve_bytes`（缺省/旧记录按 0），预留随 `pods.json` 持久化，停启 Pod、
  重启服务都保留，只有删除 Pod 才释放；
- **预留、已提交层、下载暂存与拉取的提前留量共用一个字节限额**
  （`CACHE_QUOTA_BYTES`），合计不得超额；慢拉取期间用已缓存镜像创建带预留的
  Pod 不必等下载、也不靠清退镜像；拉取不能占用已留给 Pod 的容量，
  空间不足则 job 失败并按原规则清理本次下载；
- **层文件与下载暂存共用一个字节限额**（`CACHE_QUOTA_BYTES`）；
- **配额不足时按 LRU 只清退没有 Pod 引用的镜像**；删除层前做引用计数，
  其他缓存镜像和本次拉取仍需要的共享层一律保留；清退后仍不够则
  job 失败并返回 `INSUFFICIENT_SPACE`；Pod 预留不足时建 Pod 返回 507 且
  不留记录、不占额度，`pods.json` 写盘失败会回滚内存中的新 Pod；
- **拉取失败自动回滚**：删除本次新提交的层和整个 staging 目录；
  未下齐/失败的镜像状态不是 available，不能启动 Pod；已清退的空闲镜像不找回；
- **API 查询当前可用镜像、每层引用关系和字节占用**；
- **Docker Compose 一键启动**，并附带可运行的演示脚本和逐条 curl 手册
  （`docs/DEMO.md`），覆盖**共享层复用**与**断传清理**。

> 本仓库在一个没有 Docker daemon 的沙箱中完成开发与自测：应用本身用真实
> uvicorn 进程 + HTTP 套件验证通过（见 `docs/DELIVERY.md`）。Compose 文件按
> 标准编写，目标环境装有 Docker Engine + Compose v2 即可直接启动。

## 快速开始（Docker Compose）

```bash
docker compose up --build -d
# 等待健康检查
curl -sS http://127.0.0.1:8080/health
# 一键演示（自动跑共享层 / 并发锁 / Pod 启停 / 断传 / 清退 / 预留与释放并断言）
./scripts/demo.sh
# 或查看逐条 curl： docs/DEMO.md
```

- 宿主机端口 **8080** → 容器 8000；数据卷 `edge-cache-data` 挂到 `/data`
  （内含 `registry/` 种子源与 `cache/` 缓存）。
- Compose 把配额设为 **4 MiB**，与内置演示镜像尺寸配套，清退场景结果确定。
- 想重置演示状态：`curl -X POST http://127.0.0.1:8080/api/v1/admin/reset`
  （Compose 中 `ENABLE_RESET=true`）。

## 本地直接运行（不用 Docker）

需要 Python 3.11+ 和依赖（`pip install -r requirements.txt`，或用 `uv`）：

```bash
export DATA_DIR=./.data
export CACHE_QUOTA_BYTES=4194304
export REGISTRY_BASE_URL=http://127.0.0.1:8000
python -m uvicorn app.main:app --host 127.0.0.1 --port 8000
# 另一个终端：
BASE_URL=http://127.0.0.1:8000 python3 scripts/demo.py
```

## 架构与数据流

```
                         同一个 FastAPI 进程
┌──────────────────────────────────────────────────────────────┐
│  缓存 API (/api/v1)            内置本地镜像源 (/v2, OCI v2)    │
│  images/pull -> PullManager    /v2/_catalog                  │
│  pulls/{id}  进度/结果          /v2/{repo}/manifests/{ref}    │
│  pods 启停/删除                 /v2/{repo}/blobs/{sha256:...}  │
│  usage / layers                （种子镜像 + 故障/限速钩子）    │
│  admin/reset                                                  │
└───────────────┬───────────────────────────────┬──────────────┘
                │ httpx 流式拉取（loopback HTTP）│
                ▼                                │ 读
┌──────────────────────────────────────────────────────────────┐
│ <DATA_DIR>/registry/   种子 OCI 布局: blobs/sha256 + manifests│
│ <DATA_DIR>/cache/                                            │
│   blobs/sha256/<hex>   已提交层（内容寻址，共享只存一份）      │
│   staging/<pull-id>/<hex>.part  下载暂存（与层共用配额）      │
│   images/<key>.json    完整镜像记录（manifest/层摘要/尺寸）   │
│   pods.json            模拟 Pod 记录（镜像引用/pin/reserve_bytes 预留）│
└──────────────────────────────────────────────────────────────┘
```

一次拉取的生命周期：

1. `POST /api/v1/images/pull` 同步占用全局 pull 槽并创建 job（202）；
   已有活动 job 时返回 409。
2. 后台任务从内置源取 manifest（校验 `Docker-Content-Digest`）、config，
   得到完整层描述符（摘要 + 尺寸）。
3. 已存在且按摘要命名的层直接复用，记入 `reused_layers`。
4. 计算 `磁盘已用(层+staging) + ΣPod reserve_bytes + 缺失层字节`；超配额则
   调用清退（Pod 预留不可回收）：
   - 候选 = 状态 available 且不被任何 Pod 记录引用的镜像，按
     `last_used_at` 升序（LRU）；
   - 逐个删除镜像记录，再删除**无任何剩余镜像记录引用、且不在本次拉取
     所需摘要集合中**的层文件（引用计数）；
   - 仍不足 → job 失败 `INSUFFICIENT_SPACE`（不开始下载）。
5. 缺失层流式写入 staging，边下载边算 sha256；完成后比对摘要与尺寸，
   通过才原子 `os.replace` 进 `blobs/`。
6. 全部层就绪后写镜像记录，job `succeeded`。此后才能创建 Pod。
7. 任一步失败：删 staging 目录 + 删除本次新提交且无记录引用的层，
   job `failed` 并带结构化错误码。

## API 一览

| 方法与路径 | 说明 |
|---|---|
| `GET /health` | 健康检查（含配额、活动 pull） |
| `GET /` | 服务入口/链接 |
| `GET /docs` | FastAPI 交互式 Swagger |
| `GET /api/v1/source` | 内置源信息与种子镜像清单 |
| `GET /api/v1/images` | 当前可用（完整）镜像列表（含层、大小、使用它的 Pod） |
| `GET /api/v1/images/{reference}` | 单个镜像详情，如 `/api/v1/images/demo-app:v1` |
| `POST /api/v1/images/pull` | 发起拉取；body `{"image":"demo-app:v2"}`；可选 `fault`、`fault_after_bytes`、`throttle_bps` |
| `GET /api/v1/pulls` / `/api/v1/pulls/{id}` | 拉取 job 列表/进度与结果（`reused_layers`、`evictions`、`error`） |
| `GET /api/v1/usage` | 配额与统一核算：`quota_bytes/used_bytes/committed_layer_bytes/staging_bytes`（磁盘口径），以及单列的 `pod_reserved_bytes`（Pod 临时盘预留合计）、`pull_reserved_bytes`（活动拉取已提前规划但尚未写盘的字节）、`reserved_bytes`、`accounted_bytes`、`allocatable_bytes`（还能分配的字节）、`free_bytes`（仅磁盘余量，向后兼容）、`pod_reservations[]`、`pull_reservations[]` |
| `GET /api/v1/layers` | 每个层文件的摘要、物理大小、`referenced_by` 镜像 |
| `POST /api/v1/pods` | 用已缓存镜像创建并启动 Pod：`{"image":"demo-app:v1","name":"web-1"}`；可选 `reserve_bytes`（预留临时盘字节，缺省 `0`，也接受别名 `reserved_bytes`） |
| `GET /api/v1/pods` / `/{id}` | Pod 列表/详情 |
| `POST /api/v1/pods/{id}/stop` / `/start` | 模拟停止/启动 |
| `DELETE /api/v1/pods/{id}` | 删除 Pod（释放镜像 pin） |
| `POST /api/v1/admin/reset` | 清空缓存/Pod/job（演示与测试用，`ENABLE_RESET` 控制） |
| `GET /v2/...` | 内置 OCI 只读源（catalog/tags/manifests/blobs，支持 HEAD） |

错误体统一为 `{"error":{"code":..., "message":...}}`：
`PULL_IN_PROGRESS`(409)、`IMAGE_NOT_AVAILABLE`(409)、`POD_ALREADY_EXISTS`(409)、
`POD_NOT_FOUND`(404)、`IMAGE_NOT_FOUND`(404)、`PULL_JOB_NOT_FOUND`(404)、
`RESET_DISABLED`(403)、`POD_RECORD_WRITE_FAILED`(500，Pod 记录写盘失败且新 Pod
已回滚)、`INSUFFICIENT_SPACE`(507，拉取清退仍不足**或** Pod 预留超出统一配额，
错误体带 `quota_bytes/used_bytes/needed_bytes/shortfall_bytes` 及
`pod_reserved_bytes/pull_reserved_bytes/requested_bytes`)；job 级失败码：
`INSUFFICIENT_SPACE`、`DOWNLOAD_INTERRUPTED`、`DIGEST_MISMATCH`、
`SOURCE_ERROR`、`MANIFEST_ERROR`。

### 拉取请求示例

```bash
# 普通拉取
curl -X POST localhost:8080/api/v1/images/pull \
  -H 'Content-Type: application/json' -d '{"image":"demo-app:v2"}'

# 断传演示（源端发 16 KiB 后断连）
curl -X POST localhost:8080/api/v1/images/pull -H 'Content-Type: application/json' \
  -d '{"image":"demo-broken:v1","fault":"abort-midstream","fault_after_bytes":16384}'

# 限速演示（字节/秒）
curl -X POST localhost:8080/api/v1/images/pull -H 'Content-Type: application/json' \
  -d '{"image":"demo-slow:v1","throttle_bps":131072}'
```

### Pod 临时盘预留示例（慢拉取期间申请、删 Pod 释放）

```bash
# 先有一个已完整缓存的镜像（示例里先拉 demo-app:v1 并等其 succeeded）
curl -X POST localhost:8080/api/v1/images/pull \
  -H 'Content-Type: application/json' -d '{"image":"demo-app:v1"}'

# 发起一个限速慢拉取，制造“下载尚未落盘”的窗口
SLOW=$(curl -sS -X POST localhost:8080/api/v1/images/pull \
  -H 'Content-Type: application/json' \
  -d '{"image":"demo-slow:v1","throttle_bps":131072}' \
  | python3 -c 'import sys,json;print(json.load(sys.stdin)["job"]["id"])')

# 慢拉取期间，用已缓存的 v1 创建批处理 Pod，并预留 512 KiB 临时盘。
# 不必等下载结束，也不会触发镜像清退；预留与拉取的提前留量一起参与配额校验。
curl -X POST localhost:8080/api/v1/pods \
  -H 'Content-Type: application/json' \
  -d '{"name":"batch-temp","image":"demo-app:v1","reserve_bytes":524288}'

# 单列 Pod 预留与还能分配的字节（pull_reserved_bytes 是拉取未写盘部分）
curl -sS localhost:8080/api/v1/usage | python3 -m json.tool

# 预留超过余量 -> 507 INSUFFICIENT_SPACE，不建 Pod、不占额度
curl -i -X POST localhost:8080/api/v1/pods \
  -H 'Content-Type: application/json' \
  -d '{"name":"too-big","image":"demo-app:v1","reserve_bytes":4194304}'

# 停/启 Pod 预留都保留；删除 Pod 才释放
curl -X POST localhost:8080/api/v1/pods/batch-temp/stop
curl -X POST localhost:8080/api/v1/pods/batch-temp/start
curl -X DELETE localhost:8080/api/v1/pods/batch-temp
curl -sS localhost:8080/api/v1/usage | python3 -m json.tool
```

`./scripts/demo.sh` 的 **Scenario E** 把上述流程做成带 24 项断言的自动演示
（观测 `pull_reserved_bytes`、预留后 `allocatable_bytes` 精确下降、
`allocatable+1` 被 507 拒绝、删 Pod 后余量精确回升）。

## 配置（环境变量）

| 变量 | 默认 | 说明 |
|---|---|---|
| `DATA_DIR` | `./data` | 数据根目录（Compose 中 `/data` + 命名卷） |
| `CACHE_QUOTA_BYTES` | `67108864`（64 MiB） | 统一字节限额：层文件 + staging + Pod `reserve_bytes` 预留 + 活动拉取未写盘计划共享；Compose 设 4 MiB |
| `PORT` | `8000` | 监听端口（同时用于推导默认 `REGISTRY_BASE_URL`） |
| `HOST` | `0.0.0.0` | 监听地址 |
| `REGISTRY_BASE_URL` | `http://127.0.0.1:$PORT` | 拉取器访问内置源的地址（容器内走 loopback） |
| `ENABLE_RESET` | `true` | 是否允许 `/api/v1/admin/reset` |
| `SEED_ON_STARTUP` | `true` | 种子缺失时自动生成内置镜像源 |

## 关键语义约定

1. **单拉取槽**：进程内一个 `active_job_id` 同步预留；不排队，并发请求直接 409。
   因此部署必须单 worker（Dockerfile CMD 即单 uvicorn 进程）。
2. **统一配额口径**：`CACHE_QUOTA_BYTES` 同时约束
   `磁盘已用(blobs 层文件 + staging 部分)` + `Σ Pod.reserve_bytes`（持久预留）
   + `Σ 活动拉取的未写盘计划(planned_download_bytes - bytes_downloaded)`。
   `/usage` 中 `used_bytes` 仍是纯磁盘口径（向后兼容），`accounted_bytes` 是
   含全部预留的合计，`allocatable_bytes = quota - accounted_bytes` 即“还能分配
   的字节”。manifest/config 元数据以 JSON 记录保存，不计入层配额。
3. **Pod 预留生命周期**：`reserve_bytes` 是批处理 Pod 临时盘的逻辑字节 hold，
   随 `pods.json` 持久化；请求省略该字段或旧记录缺字段一律按 `0`；
   stop/start 与服务重启都不改变预留；只有 `DELETE /pods/{id}` 释放。
   建 Pod 前先做配额闸门：超额抛 `INSUFFICIENT_SPACE`(507)，此时不写入任何
   状态；`pods.json` 原子替换写盘失败时回滚内存中的新 Pod，返回
   `POD_RECORD_WRITE_FAILED`(500)，不留 Pod、不占额度。
4. **Pod 与 pin**：Pod 记录（无论 `running` 还是 `stopped`）都引用其镜像；
   只有 `DELETE /pods/{id}` 才释放 pin（同时释放预留）。停止后仍可 start。
5. **拉取与预留互不侵占**：拉取规划时把 `Σ Pod.reserve_bytes` 计入预算
   （`prepare_space` 的 `pod_reserved_bytes`），清退只能删无 Pod 镜像，
   永远不能回收 Pod 预留；拉取在规划成功后即以 job 计划登记提前留量，
   此后慢拉取期间新建的带预留 Pod 会把该未写盘部分从余量中扣除。
   任一侧放不下都报 `INSUFFICIENT_SPACE`：拉取 job 失败并按既有回滚清理
   本次 staging/新层；Pod 请求失败则不留记录。
6. **清退算法**：LRU 贪心 + 层引用计数；本次拉取的全部所需摘要强制保留
   （即使属于被清退镜像），所以“本次拉取仍要用的共享层”不会被删。
7. **失败回滚边界**：只删“本次新下载并提交”的层；此前已存在的复用层绝不删。
   进程重启时启动清扫会清掉遗留 staging，并删除无记录引用的孤儿层 blob；
   Pod 记录与预留不受启动清扫影响（`pods.json` 在 `cache/` 根目录，不被清扫）。
8. **镜像可用性**：只有 manifest/config/全部层摘要校验通过并写入记录的镜像才是
   `available`；失败 job 不产生镜像记录，Pod 接口拒绝其引用。
9. **清退后不找回**：被清退的空闲镜像从列表消失；需要时重新 pull 即可
   （共享层若仍被其他镜像引用则本来就在）。

## 自测

```bash
./scripts/selfcheck.sh
# 或指定已有虚拟环境：
PYTHON=/path/to/venv/bin/python ./scripts/selfcheck.sh
```

脚本在所选解释器缺少 fastapi/uvicorn/httpx 时，若 PATH（或 `~/.local/bin`）
上有 `uv`，会自动创建项目内 `.venv` 并安装 `requirements.txt`；否则提示先
`pip install -r requirements.txt`。

- `tests/test_unit.py`（16 个用例）：OCI 层确定性摘要、种子共享 base、
  配额/清退/引用计数/空间不足、PullManager 全流程（复用、断传回滚、Pod 守卫、
  4 MiB 下精确清退 `demo-app:v2`、1 字节配额 `INSUFFICIENT_SPACE`），以及
  Pod `reserve_bytes` 全套语义（缺省/旧记录为 0、跨重载与停启持久、
  配额闸门含拉取提前留量、写盘失败回滚、删除释放、拉取不得占用 Pod 预留、
  慢拉取期间带预留 Pod 成功且拉取完成）。
- `tests/selftest.py`：自动在临时目录启动真实 uvicorn（随机端口），跑 80+ 项
  HTTP 断言（含真实 socket 断传、409 锁竞争、Pod 并发操作、清退结果与磁盘
  占用、慢拉取期间申请预留/超额 507/删 Pod 释放的精确核算，以及**杀掉并重启
  uvicorn 后 Pod 预留仍在**），最后运行 `scripts/demo.py` 的 61 项演示断言
  （含 Scenario E 预留演示）。

最近一次自测结果与环境限制见 **[`docs/DELIVERY.md`](docs/DELIVERY.md)**。

## 目录结构

```
app/
  config.py      环境配置
  errors.py      领域错误与状态码
  oci.py         OCI 摘要/确定性 tar+gzip 层/manifest/引用解析
  seed.py        6 个演示镜像的种子构建（共享 base、尺寸调优）
  registry.py    内置 OCI Distribution v2 只读源 + 故障/限速钩子
  store.py       内容寻址层库、配额核算、镜像记录、LRU 清退
  pods.py        模拟 Pod 生命周期与镜像 pin
  puller.py      拉取 job、全局槽、流式校验、清退接入、失败回滚
  api.py         /api/v1 路由与 Pydantic 模型
  main.py        create_app 工厂、lifespan、异常处理
scripts/
  seed_registry.py  单独生成种子源的 CLI
  demo.py           四场景端到端演示（stdlib，含断言）
  demo.sh           demo.py 包装
  selfcheck.sh      编译 + 单测 + 活体 HTTP 自测 + 演示
tests/
  test_unit.py      进程内单元/集成测试（unittest）
  selftest.py       真实 uvicorn 活体套件
docs/
  DEMO.md           逐条 curl 演示手册
  DELIVERY.md       交付说明：做成了什么/测到了什么/没做什么
Dockerfile
docker-compose.yml
requirements.txt
```

## 明确未做（边界）

- 没有对接**外部** registry（Docker Hub /  Harbor 等）的认证、重试与代理；
  拉取器默认只面向内置源，代码按 OCI HTTP 客户端编写，替换
  `REGISTRY_BASE_URL` 并扩展 manifest 解析即可接远程源（本交付未验证）。
- Pod 是**模拟记录**，不创建真实容器/不执行镜像；没有容器运行时集成。
- API 无鉴权/TLS/多用户；定位为可信边缘节点上的本地单节点服务。
- 单进程、单机磁盘；job 状态在内存（镜像与层持久化，重启后缓存仍在，
  但历史 job 列表清空；Pod 记录持久化）。
- 本沙箱无 Docker daemon，`docker compose up` 未在交付环境实际执行；
  Compose/Dockerfile 经过 YAML/语法与依赖版本核对，应用逻辑由原生 uvicorn
  全套测试覆盖。
