# 告警值班控制台（FastAPI + SQLite + Docker Compose）

值班工程师维护服务时暂停新故障通知，同时保证通知端不会留下"已恢复但没通知"的故障。
故障通知送达后开始确认计时：值班工程师按指纹+轮次确认已接手；逾期未确认则自动向本地
通知端投递可辨认的备班升级通知。系统由两个容器组成：

| 服务 | 端口 | 职责 |
| --- | --- | --- |
| `alert-app` | 8000 | 告警控制台：事件接入、静默管理、确认/升级、告警状态查询、发件箱 worker |
| `notifier` | 8001 | 本地通知端：接收通知（含备班升级）、模拟丢回执、按通知号去重、展示最终状态 |

## 快速启动

```bash
docker compose up --build
# 控制台:   http://localhost:8000/
# 通知端:   http://localhost:8001/
```

`LOSE_FIRST_N=1` 表示每个**新通知号**的首次投递返回 HTTP 500（回执丢失，消息已落库），
应用随后用**同一个通知号**重试，通知端去重后返回成功。设为 0 可关闭模拟。

无 Docker/PyPI 的环境可用标准库 runner 启动（业务逻辑与 FastAPI 版本完全共用 `common/`）：

```bash
ALERT_PORT=8000 NOTIFIER_PORT=8001 \
NOTIFIER_URL=http://127.0.0.1:8001 \
ALERT_DB_PATH=./data/alerts.db NOTIFIER_DB_PATH=./data/notifier.db \
python3 -I runner/__main__.py
```

## 事件接入 API

`POST /api/events`

```json
{ "fingerprint": "hostA/disk", "seq": 1, "kind": "firing", "summary": "disk 92%" }
```

- `kind`：`firing`（触发）或 `recovery`（恢复）
- `(fingerprint, seq)` 唯一；`seq` 在同指纹内严格递增

### 幂等与顺序规则

| 场景 | 行为 |
| --- | --- |
| 同指纹同序同文重试 | 返回 `duplicate_replayed`，沿用原结果，不产生新通知 |
| 同指纹同序异文 | HTTP 409 `conflicting_event`，拒绝 |
| 旧序号（`seq <= current_seq`） | HTTP 409 `stale_event`，当前状态不被改写 |
| 无告警时的恢复 | HTTP 409 `stale_event` |
| 恢复后再次触发 | 轮次（round）+1，视为新一轮，重新走触发/恢复通知 |

## 静默规则

- `POST /api/silence`，body：`{"duration_seconds": 60, "reason": "维护"}`
  （也支持绝对时间 `until_ts`）；`DELETE /api/silence` 立即解除；`GET /api/silence` 查询。
- 静默期内的新触发**只更新告警**（序号/摘要），不产生通知。
- **此前已通知故障的恢复不受静默影响**，恢复通知照常入发件箱。
- 静默到期（或手动解除）后，worker 只补发**仍在触发且本轮从未通知**的故障；
  静默期内已经恢复的轮次保持静默，不会补发。

## 通知投递与去重

- 通知号格式：`{fingerprint}#r{round}:{kind}`，同一轮的 firing/recovery/escalation 各一个
  稳定号码，重试永远复用该号码。
- 发件箱表（`notifications`）状态机：`pending → in_transit → delivered`，
  失败按 `attempts` 退避重试（1s 起，上限 30s）。
- **同指纹严格按状态顺序送达**：前一条未 delivered，后一条不会发出。
- 通知端以通知号为主键去重：首次见到的号码落库；同号重试返回 `duplicate: true`，
  只累加 `attempts_seen`；同号异文返回 409。
- 两个 SQLite 库都挂载在 Docker volume，重启后发件箱继续投递、通知端记录保留，
  不漏发、不重复；迟到的旧序号事件无法覆盖恢复后的状态。

## 值班确认与逾期备班升级

### 确认时限设置

- `GET/PUT /api/settings`，PUT body：`{"ack_timeout_seconds": 60}`（`0` 表示关闭升级）。
- 时限只作用于**后续新触发的轮次**；已经固定的期限不会被追溯修改。
- 也可用环境变量 `ACK_TIMEOUT_SECONDS` 作为新库的初始值（默认 60 秒）。

### 期限何时开始计时

- 触发通知经发件箱**确认送达**、且该轮**仍在触发**时，才固定该轮的确认期限
  （`deadline_ts = 送达时间 + ack_timeout_seconds`），升级记录进入 `scheduled`。
- **静默期内未通知的故障不计时**；静默解除后补发通知，送达时才开始计时。
- 送达前已经恢复、或已被确认的轮次不会产生期限。

### 确认（按指纹 + 轮次）

- `POST /api/alerts/{fingerprint}/acknowledge`，body：`{"round": 2}`；
  省略 `round` 时默认确认该指纹的当前轮。
- 确认是**轮次级**的：旧轮确认不会影响再次触发产生的新轮；不存在的轮次/指纹返回 409。
- 确认会取消该轮**尚未开始投递**的待升级（状态置 `cancelled_ack`）；重复确认幂等。

### 恢复如何影响升级

- 恢复事件停止待升级计时：`scheduled` 的升级置 `cancelled_recovery`。
- 取消只作用于未投递的升级，**不会阻塞恢复通知**；恢复通知与升级共用同一发件箱，
  同指纹顺序保证 firing → escalation → recovery 的送达次序。

### 到期升级（状态机）

- worker 每个 tick 执行 `sweep_escalations`：到期时若仍在触发且未确认，则向本地通知端
  投递一条升级通知，升级记录转为 `in_flight`，送达后转为 `delivered`。
- 升级通知可辨认：`kind=escalation`、通知号 `{fingerprint}#r{round}:escalation`，
  摘要带【备班升级】前缀并引用原触发通知号。
- **一旦开始投递即不可变**：丢回执仍用原通知号重试；迟到的确认不得抹去升级记录；
  恢复也不能取消它。确认/恢复只能取消仍处于 `scheduled` 的升级。

升级记录状态：`scheduled → in_flight → delivered`，或 `scheduled → cancelled_ack /
cancelled_recovery`。所有状态（期限、确认、待发/在途升级）均在 SQLite 持久化，重启后继续。

## 其他 API

| 方法/路径 | 说明 |
| --- | --- |
| `GET /api/alerts` | 告警列表（含当前轮 firing/recovery/escalation 通知状态、确认时间、升级状态与期限）+ 当前静默状态 |
| `GET /api/alerts/{fingerprint}/events` | 单指纹事件历史 |
| `POST /api/alerts/{fingerprint}/acknowledge` | 按轮次确认故障（body 可带 `round`，省略则当前轮） |
| `GET /api/notifications` | 发件箱明细（状态、尝试次数、错误、入队/送达时间） |
| `GET /api/escalations` | 备班升级记录（状态、期限、升级通知号、时间戳） |
| `GET/PUT /api/settings` | 查询/设置后续告警的确认时限 |
| `GET /api/notifications`（通知端 8001） | 通知端收到的最终状态（含 escalation 类型） |
| `GET /health` | 健康检查 |

## 目录结构

```
common/        # 框架无关的核心逻辑（事件、静默、发件箱、通知端去重）+ SQLite schema
app/           # FastAPI 告警控制台（后台 worker 线程）
notifier/      # FastAPI 本地通知端（丢回执模拟）
runner/        # 纯标准库 HTTP runner，复用 common，供无 PyPI 环境运行与自测
web/           # 两个网页（原生 HTML/CSS/JS，2s 自动刷新）
tests/e2e.py   # 端到端关键链路自测（真实 HTTP + SQLite，无第三方依赖）
Dockerfile / Dockerfile.notifier / docker-compose.yml
```

## 自测

```bash
python3 -I tests/e2e.py
```

覆盖：健康检查与页面/静态资源、幂等/冲突/旧序拒绝、触发恢复全链路、丢回执同号重试、
静默期抑制触发但恢复照发、静默到期仅补发仍触发告警、恢复后再触发新一轮、
同指纹顺序投递、进程重启持久化不重不漏、非法载荷校验、确认取消待升级、
逾期未确认投递备班升级（同号重试、迟到确认不抹记录）、恢复停止待升级计时且不阻塞恢复通知、
静默未通知不计时、旧轮确认不影响新轮、在途升级跨确认/恢复/重启保持、确认时限设置校验与仅作用于后续轮次。
