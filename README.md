# 节点排空值班台

检修 Kubernetes 节点前的排空工具：FastAPI 网页选节点，先封锁，再按轮次驱逐
Pod，只在集群确认后才提示“可下线”。同一站点还提供“卷接回”值班页：把重建
StatefulSet 的新 PVC 接回原来那块保留盘。

## 节点排空规则

| 要求 | 实现 |
| --- | --- |
| 先标记不可调度，再列出本轮 Pod | `DrainManager.start()` 先 `PATCH` 节点 `spec.unschedulable=true`，再 `GET` 该节点的 Pod；封锁失败则不会产生轮次、也不会展示任何待驱逐 Pod |
| 保留 DaemonSet 与静态 Pod | `Pod.exempt_reason`：`DaemonSet`、`静态 Pod`（mirror pod / config.source=file,http）、以及已结束（Succeeded/Failed）的 Pod 均不驱逐，也不阻挡“可下线” |
| 用 Eviction 按 UID 驱逐 | `POST /api/v1/namespaces/{ns}/pods/{name}/eviction`（`policy/v1`），`deleteOptions.preconditions.uid` 为列表时的 UID |
| 同名替代者留待续排 | 若同名 Pod 的 UID 已变化，旧 UID 的驱逐决定不迁移；新对象在执行中被标为 `留待续排`，在重新读取时进入新的一轮 |
| 两节点并行不超共用 PDB 额度 | 预算判定完全交给 API Server：它返回 429 即视为“受预算阻挡”。应用不做本地配额缓存，因此并行轮次共享同一份额度 |
| 页面标出受预算阻挡的 Pod，同轮继续 | 429 只影响该 Pod 的状态行（`受预算阻挡`），循环继续处理下一个 Pod |
| 中断保留封锁与已发生的驱逐 | 中断只阻止后续驱逐；节点保持封锁，轮次记录与已发出的驱逐都保留 |
| 继续排空重新读取集群 | `resume()` 重新 `GET` 节点与 Pod，必要时补封锁，然后 `refresh()` 对账，不会沿用旧快照 |
| 获准驱逐但未离开显示“待退出” | 驱逐成功后状态为 `待退出`，直到再次检查发现对象已消失才变为 `已离开` |
| 复核后才显示可下线 | `_verify_offline()` 每次独立重读：节点当前仍不可调度 **且** 已无普通 Pod，才置为“可下线” |
| 本地演练端 | `simulator/` 提供本地 Kubernetes API 演练端（节点/Pod/PDB/Eviction 子资源），网页可调预算、同名替换、令 Pod 退出 |
| docker compose 启动 | `docker compose up --build` |

## 卷接回规则

重建后的 StatefulSet 会申请同名的新 PVC，但保留盘（`Retain` + `Released`）
不会自动交回。值班页 `/rebind` 的做法是：填写 PV 名、新 PVC 的命名空间与名称，
页面读取卷和新旧申请，列出两者的 UID 和完整校验清单，再由人确认。

| 要求 | 实现 |
| --- | --- |
| 只处理 Retain、Released 且原 PVC 已删除 | 校验 `spec.persistentVolumeReclaimPolicy=Retain`、`status.phase=Released`；原 PVC 以卷上 `claimRef.uid` 判定：原对象仍存在则拒绝，同名但 UID 不同则说明原对象已删除；卷上没有 `claimRef` 时无法确认，同样拒绝 |
| 查看卷和新旧申请的 UID | 页面同时显示卷 UID、`claimRef` 中的原 PVC 名与 UID、新 PVC 名与 UID；同名重建时新旧 UID 不同 |
| 新 PVC 须在原命名空间 | 与卷 `claimRef.namespace` 比较，不同命名空间直接拒绝 |
| 新 PVC 处于 Pending 并指定该 PV | 校验 `status.phase=Pending` 且 `spec.volumeName` 等于该卷 |
| 仅支持无 StorageClass 的 Filesystem | 卷与新 PVC 都不得声明 `storageClassName`，两者的 `volumeMode` 均须为 `Filesystem` |
| 容量与访问模式须满足申请 | 解析 Kubernetes quantity 比较容量；新 PVC 的每个 `accessModes` 都必须被卷支持 |
| 确认时通过 API 回查并重新校验 | `RebindManager.confirm()` 重新 `GET` 卷与新 PVC，并重跑整张清单，不信任页面快照 |
| 卷或目标换 UID / 原归属有变 / 条件更新冲突时提示重新核对 | 卷 UID、目标 PVC UID、`claimRef` 三元组（namespace/name/uid）任一变化即停止；写入带 `resourceVersion` 前置条件，409 映射为“条件更新冲突” |
| 一次把 claimRef 换成含目标 UID 的引用，保留其他字段和数据 | 一次 `PUT`（`replace`）写回从集群读到的整个对象，只改 `spec.claimRef`，容量、访问模式、StorageClass、卷源、标签注解全部原样保留 |
| 回查 PV 与该 UID 的 PVC 都 Bound 且互指才显示已绑定 | 打开详情或点“重新回查”时重新读取：`PV.status.phase=Bound` 且 `claimRef` 命中目标 UID，`PVC.phase=Bound` 且 `volumeName` 回指 |
| 未完成显示待绑定；目标消失或 API 失败给出原因 | 状态机 `待绑定` / `目标已消失` / `接口失败`，消息中带出具体的 `phase`、`volumeName` 或异常文本 |
| 演练预置一个保留卷和两个候选申请，可同名重建申请、手动推进绑定 | 演练端预置 `pv-cache-data`（Retain/Released，原 PVC 已删除）与 `shop/data-cache-0`、`other/data-cache-0` 两个 Pending 申请；控制台可同名重建申请/卷、删除申请、手动“推进绑定”扮演控制器 |

一次交接进入“已写入”后不可再确认；需要换目标时回到 `/rebind` 重新核对，
会生成新的交接记录。写入之后即使控制器尚未完成，也不会重复写。

## 启动（docker compose）

```bash
docker compose up --build
```

* 值班台：<http://localhost:8000>
  * 节点排空：<http://localhost:8000/>
  * 卷接回：<http://localhost:8000/rebind>
* 演练控制台：<http://localhost:8080>

值班台在 compose 中通过 `DRAIN_KUBE_HOST=http://simulator:8080` 直连演练端，
无需 kubeconfig。

## 连接真实集群

程序支持三种模式，均通过环境变量配置：

```bash
# 集群内（ServiceAccount）
DRAIN_KUBE_MODE=in-cluster

# 运维机上的 kubeconfig
DRAIN_KUBE_MODE=kubeconfig DRAIN_KUBECONFIG=~/.kube/config DRAIN_KUBE_CONTEXT=prod

# 显式 API Server + Bearer Token
DRAIN_KUBE_MODE=host DRAIN_KUBE_HOST=https://10.0.0.1:6443 \
  DRAIN_KUBE_TOKEN_FILE=/var/run/secrets/token DRAIN_KUBE_CA_CERT=/etc/ca.crt
```

所需权限（ClusterRole）：

```yaml
rules:
  - apiGroups: [""]
    resources: ["nodes"]
    verbs: ["get", "list", "patch"]
  - apiGroups: [""]
    resources: ["pods"]
    verbs: ["get", "list"]
  - apiGroups: [""]
    resources: ["pods/eviction"]
    verbs: ["create"]
  - apiGroups: ["policy"]
    resources: ["poddisruptionbudgets"]
    verbs: ["get", "list"]
  # 卷接回
  - apiGroups: [""]
    resources: ["persistentvolumes"]
    verbs: ["get", "list", "update"]
  - apiGroups: [""]
    resources: ["persistentvolumeclaims"]
    verbs: ["get", "list"]
```

`persistentvolumes` 只需要 `update`（而不是 `patch`）：交接写入是带
`resourceVersion` 的整对象替换，冲突时 API Server 返回 409，页面据此要求重新核对。

可选：`DRAIN_STATE_FILE=/data/rounds.json` 将轮次记录（封锁决定、已发出的
驱逐、状态行）和已经确认过的卷交接记录落盘，进程重启后仍能“继续排空”或回看
交接。集群仍是唯一事实来源：续排时一定会重新读取节点与 Pod，交接页也一定会
重新读取 PV 与 PVC；文件里不保存绑定结论。

## 本地开发

```bash
python3 -m pip install -r requirements.txt
python3 -m pip install -r tests/requirements-dev.txt   # pytest + httpx
python3 -m pytest
```

不装依赖直接跑演练端与值班台：

```bash
uvicorn simulator.main:app --port 8080
DRAIN_KUBE_HOST=http://127.0.0.1:8080 DRAIN_SIM_URL=http://127.0.0.1:8080 \
  uvicorn app.main:app --port 8000
```

## 页面状态含义

| 状态 | 含义 |
| --- | --- |
| 待驱逐 | 本轮尚未对其发出 Eviction |
| 待退出 | Eviction 已被接受，Pod 对象仍在（含删除中） |
| 已离开 | 重新读取后该 UID 已不在节点上 |
| 受预算阻挡 | API Server 以 429 拒绝，通常因 PDB；同轮其他 Pod 继续 |
| 留待续排 | 同名替代者或驱逐冲突，留给下一轮处理 |

“可下线”只在轮次页面显示，并且必须同时满足：节点不可调度、节点上已无普通
Pod。DaemonSet、静态 Pod 和已结束的 Pod 不计入。

## 卷接回页面状态含义

| 状态 | 含义 |
| --- | --- |
| 校验未通过 | 清单中有检查项失败；页面逐条列出原因，不能确认 |
| 可交接 | 本次核对全部通过，可以确认 |
| 需要重新核对 | 确认时发现卷或目标 UID 变化、原归属变化，写入已停止 |
| 条件更新冲突 | 回查之后卷被其他操作改动，`resourceVersion` 前置条件失败 |
| 待绑定 | `claimRef` 已换成含目标 UID 的引用，控制器尚未完成 |
| 已绑定 | 回查显示 PV 与该 UID 的 PVC 都是 `Bound` 且互相指向 |
| 目标已消失 | 卷或目标 PVC 在确认/回查时已不存在 |
| 接口失败 | 读取或写入 Kubernetes API 失败，消息中带原因 |

## 目录

```
app/
  main.py      FastAPI 路由（表单 POST + redirect，刷新不会重复驱逐或重复写入）
  drain.py     排空轮次编排、状态机、复核逻辑
  rebind.py    卷接回：校验清单、回查、条件更新、绑定判定
  kube.py      Kubernetes 客户端封装（节点、Pod、Eviction、PDB、PV/PVC）
  models.py    轮次、Pod、PV/PVC 与交接状态模型
  store.py     可选的轮次与交接记录落盘
  templates/   页面（index / round / rebind / rebind_detail）
simulator/
  main.py      本地 Kubernetes API 演练端 + 控制台（含 PV/PVC 与模拟控制器）
tests/         针对演练端的端到端测试
```

## 设计取舍

* **预算判定以 API Server 为准。** 页面展示的 PDB 数字仅供解释；是否放行由
  429 决定。这样多节点并行、多副本进程都不会超额。
* **UID 是对象身份。** 所有驱逐都带 UID 前置条件；同名重建不会被误驱逐。
  卷接回同理：原申请与新申请都按 UID 判断，StatefulSet 同名重建不会被误认为
  “原申请还在”。
* **复核是独立读。** “可下线”和“已绑定”都不依赖页面/轮次缓存，每次检查都重新
  读取集群。
* **中断不清状态。** 中断只切换阶段；封锁和已发出的驱逐保留，续排时重新读取。
* **交接是一次条件写。** 校验看到什么就写什么：`claimRef` 带上实际读取到的目标
  UID，整对象回写并带 `resourceVersion`；任何一方在回查后变化都不会被覆盖。
