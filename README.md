# mairflow-mcp

让 Codex、Claude 等 AI 助手直接查看和操作 **Apache Airflow 3.x** 的 [MCP](https://modelcontextprotocol.io) 服务器：巡检失败任务、看运行进度、读日志和实际执行的 SQL、查任务为什么卡住，需要时也能触发和重跑。

- 要求：Airflow **3.x**（按 3.3.1 的 API 实现和验证）、Python ≥ 3.10、[uv](https://docs.astral.sh/uv/)
- 不支持 Airflow 2.x（`/api/v1`、Basic Auth）

## 能做什么

直接用自然语言提问，例如：

| 你问 | 用到的工具 |
| --- | --- |
| 今天有哪些任务失败了？ | `get_failure_report`：一次调用覆盖所有 DAG |
| `dw_daily` 现在跑到哪了？ | `get_dag_run_summary`：进度、各状态数量、正在跑的任务及时长 |
| `load_orders` 为什么报错？把日志贴出来 | `get_task_logs`：可只看包含 `error` 的条目，堆栈完整保留 |
| `load_orders` 昨天实际跑的 SQL 是什么？ | `get_task_instance`：渲染后的模板，分区日期已填好 |
| `load_orders` 为什么一直在排队？ | `get_task_instance` 给出卡住原因，配合 `list_pools` 看资源池 |
| `dw_daily` 上线了哪些任务、依赖关系是什么？ | `list_dag_tasks` |
| 我的 DAG 怎么在列表里看不到了？ | `list_import_errors`：解析失败的文件及堆栈 |
| 把今天失败的任务重跑一下 | `clear_task_instances`：先预览会清除哪些任务，确认后才执行 |

## 快速开始

### 1. 安装 uv

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

### 2. 添加到客户端

以下配置用账号密码登录 Airflow（令牌过期会自动续期），并默认开启只读模式。想避免密码明文写在配置里，见[认证方式](#认证方式)里的 macOS 钥匙串方案。

**Codex**：在 `~/.codex/config.toml` 中添加

```toml
[mcp_servers.airflow]
command = "uvx"
args = ["--from", "git+https://github.com/xibbbbb22-max/mairflow-mcp", "mairflow-mcp"]
startup_timeout_sec = 120

[mcp_servers.airflow.env]
AIRFLOW_BASE_URL = "https://airflow.example.com"
AIRFLOW_USERNAME = "<账号>"
AIRFLOW_PASSWORD = "<密码>"
MAIRFLOW_READ_ONLY = "true"
MAIRFLOW_TIMEZONE = "Asia/Shanghai"
```

`startup_timeout_sec`：首次启动或升级后要下载依赖，Codex 默认 30 秒的启动超时在网络较慢时可能不够。也可以用命令添加：`codex mcp add airflow --env AIRFLOW_BASE_URL=... --env AIRFLOW_USERNAME=... --env AIRFLOW_PASSWORD=... --env MAIRFLOW_READ_ONLY=true -- uvx --from git+https://github.com/xibbbbb22-max/mairflow-mcp mairflow-mcp`

**Claude Code**：

```bash
claude mcp add airflow \
  --env AIRFLOW_BASE_URL=https://airflow.example.com \
  --env AIRFLOW_USERNAME=<账号> \
  --env AIRFLOW_PASSWORD=<密码> \
  --env MAIRFLOW_READ_ONLY=true \
  --env MAIRFLOW_TIMEZONE=Asia/Shanghai \
  -- uvx --from git+https://github.com/xibbbbb22-max/mairflow-mcp mairflow-mcp
```

**Claude Desktop 等使用 JSON 配置的客户端**：

```json
{
  "mcpServers": {
    "airflow": {
      "command": "uvx",
      "args": ["--from", "git+https://github.com/xibbbbb22-max/mairflow-mcp", "mairflow-mcp"],
      "env": {
        "AIRFLOW_BASE_URL": "https://airflow.example.com",
        "AIRFLOW_USERNAME": "<账号>",
        "AIRFLOW_PASSWORD": "<密码>",
        "MAIRFLOW_READ_ONLY": "true",
        "MAIRFLOW_TIMEZONE": "Asia/Shanghai"
      }
    }
  }
}
```

### 3. 验证

重启客户端，问一句"Airflow 健康状态怎么样"。返回 Airflow 版本号和 scheduler 等组件的状态即说明连通。连不上时见[常见问题](#常见问题)。

## 认证方式

> 本文有两种"令牌"，不要混淆：**Airflow 令牌**是 Airflow 签发的 JWT，用来访问 Airflow API；**MCP 访问令牌**（`MAIRFLOW_MCP_TOKEN`）只在[远程部署](docs/remote-deployment.md)时用于客户端连接 MCP 服务。

| 方式 | 配置 | 令牌过期后 | 适用 |
| --- | --- | --- | --- |
| 账号密码 | `AIRFLOW_USERNAME` + `AIRFLOW_PASSWORD` | 自动重新登录，无感 | 推荐 |
| 账号密码 + macOS 钥匙串 | 同上，密码从钥匙串读取 | 自动重新登录，无感 | 推荐长期使用，配置文件里不出现密码 |
| 只用 Airflow 令牌 | `AIRFLOW_TOKEN` | 默认 24 小时过期，需手动更换 | 账号只能 SSO 登录、拿不到密码时 |

工作原理：MCP 用账号密码调用 Airflow 的 `POST /auth/token` 换取令牌，以 `Authorization: Bearer <令牌>` 访问 `/api/v2`；收到 401 时自动重新登录并重试一次。Simple auth manager 和 FAB auth manager 都支持。同时配置 `AIRFLOW_TOKEN` 和账号密码时，先用令牌，过期后用账号密码续期。

先确认你的账号能用密码换取令牌。第一条命令读入密码（不显示、不进命令历史），第二条返回 `201` 即可；返回 401/403 通常说明该账号只能 SSO 登录，需要找管理员开一个用密码登录的专用账号：

```bash
read -s -p "Airflow 密码: " AF_PW; echo
```

```bash
curl -s -o /dev/null -w '%{http_code}\n' -X POST https://airflow.example.com/auth/token \
  -H 'Content-Type: application/json' -d "{\"username\":\"<账号>\",\"password\":\"$AF_PW\"}"
```

### 把密码存进 macOS 钥匙串

**1. 存入本地钥匙串**（按提示输入两次密码，输入时不显示）：

```bash
security add-generic-password -a <账号> -s mairflow-mcp -w
```

「密码」App 或 Safari 保存的网站密码通常同步在 iCloud 钥匙串中，`security` 命令读取不到（报 `could not be found`），所以需要单独存一份。以后改了 Airflow 密码，在上面的命令里加 `-U` 再执行一次即可覆盖。

**2. 确认能读出**（打印 `ok` 即可）。如果弹窗询问是否允许访问，选「始终允许」，否则客户端在后台启动 MCP 时会卡在弹窗上：

```bash
security find-generic-password -s mairflow-mcp -w >/dev/null && echo ok
```

**3. 修改配置**：通过 `/bin/sh` 先从钥匙串读出密码，再启动服务。以 Codex 为例，替换[快速开始](#2-添加到客户端)中的配置：

```toml
[mcp_servers.airflow]
command = "/bin/sh"
args = ["-c", "AIRFLOW_PASSWORD=\"$(security find-generic-password -s mairflow-mcp -w)\" exec uvx --from git+https://github.com/xibbbbb22-max/mairflow-mcp mairflow-mcp"]
startup_timeout_sec = 120

[mcp_servers.airflow.env]
AIRFLOW_BASE_URL = "https://airflow.example.com"
AIRFLOW_USERNAME = "<账号>"
MAIRFLOW_READ_ONLY = "true"
MAIRFLOW_TIMEZONE = "Asia/Shanghai"
```

读取钥匙串失败时，服务会报 `AIRFLOW_USERNAME and AIRFLOW_PASSWORD must be set together` 并拒绝启动，回到第 2 步检查。

### 只用 Airflow 令牌

用账号密码换一个令牌（`$AF_PW` 用上面的 `read -s` 读入），把返回的 `access_token` 填进 `AIRFLOW_TOKEN`，不再配置 `AIRFLOW_USERNAME` / `AIRFLOW_PASSWORD`：

```bash
curl -s -X POST https://airflow.example.com/auth/token \
  -H 'Content-Type: application/json' -d "{\"username\":\"<账号>\",\"password\":\"$AF_PW\"}"
```

令牌以 `Authorization: Bearer` 发送，任何 Airflow API 认可的 Bearer 令牌都可以用。令牌默认 24 小时过期（`[api_auth] jwt_expiration_time`），过期后工具会提示"rejected AIRFLOW_TOKEN"，换新令牌并重启客户端即可。

## 安全建议

- **默认只读**：`MAIRFLOW_READ_ONLY=true` 时只提供查看类工具。AI 读到的日志、DAG 描述等内容来自外部，可能夹带误导性的指令，只读模式能避免它被诱导去操作 Airflow。
- **写操作逐次确认**：需要触发、重跑时把 `MAIRFLOW_READ_ONLY` 改为 `"false"`，并让客户端每次调用前先问你。Codex 的配置如下；Claude Code 默认也会在调用工具前请求确认。

  ```toml
  [mcp_servers.airflow.tools.trigger_dag_run]
  approval_mode = "prompt"

  [mcp_servers.airflow.tools.clear_task_instances]
  approval_mode = "prompt"

  [mcp_servers.airflow.tools.pause_dag]
  approval_mode = "prompt"

  [mcp_servers.airflow.tools.unpause_dag]
  approval_mode = "prompt"
  ```

- **专用低权限账号**：给 MCP 单独开一个 Airflow 账号，只读用途给 Viewer 角色即可。用个人账号时，Airflow 审计日志里分不清人工操作和 AI 操作。
- **数据会发给模型服务商**：日志、SQL、运行参数会作为对话内容发给客户端背后的模型。日志里可能有业务数据，请先确认公司的数据外发规定。
- **保护配置文件**：配置里有密码时，执行 `chmod 600 ~/.codex/config.toml`，并且不要同步到 Git 等地方。

## 工具列表

### 巡检与运行状态

| 工具 | 说明 |
| --- | --- |
| `get_failure_report` | 时间段内（默认今天）所有 DAG 中当前仍失败、等待重试、上游失败的运行和任务，按 DAG 分组，最严重的在前；已重跑成功的不算 |
| `get_dag_run_summary` | 一次运行的全貌：自动选中当前运行（没有运行中的就选最近一次），读取全部任务，给出进度、各状态数量，以及正在跑（含时长）、失败、重试、等待中的任务 |
| `list_dag_runs` | 运行记录，默认最新在前；`dag_id` 传 `~` 查所有 DAG |
| `get_dag_run` | 单次运行详情（conf、数据区间、DAG 版本等） |
| `get_health` | Airflow 版本，以及元数据库、scheduler、triggerer、dag processor 的状态 |

### 排查任务

| 工具 | 说明 |
| --- | --- |
| `get_task_instance` | 单个任务实例详情：状态、尝试次数、耗时、资源池/队列/机器、**渲染后的模板字段**（实际执行的 SQL 或命令）；任务还没跑时给出**卡住的原因**（资源池已满、上游未完成、等待重试及下次重试时间等） |
| `get_task_logs` | 任务日志，默认最近一次尝试的末尾 200 行；`contains` 只看包含关键词的条目，带堆栈的条目整条保留 |
| `list_task_instances` | 任务实例列表：一次运行的、一个 DAG 所有运行的（`dag_run_id` 默认 `~`），或所有 DAG 的（`dag_id` 传 `~`）；可按状态、任务名、时间段筛选 |
| `list_pools` | 资源池槽位占用，标出已满的池 |
| `list_import_errors` | 解析失败的 DAG 文件及堆栈 |

### DAG 与代码

| 工具 | 说明 |
| --- | --- |
| `list_dags` | DAG 列表，可按名称、标签、是否暂停、最近一次运行状态筛选 |
| `get_dag` | 单个 DAG 详情（调度、参数、负责人、文件位置、文档等） |
| `list_dag_tasks` | DAG 当前上线版本中的全部任务：算子、下游依赖、非默认配置（重试、资源池、触发规则、超时）；不需要有运行记录 |
| `get_dag_source` | DAG 源码，带行号（与报错堆栈中的行号对应），可只看指定行 |

### 写操作（只读模式下不提供）

| 工具 | 说明 |
| --- | --- |
| `trigger_dag_run` | 触发一次运行，可传 `conf` 和 `logical_date` |
| `pause_dag` / `unpause_dag` | 暂停 / 恢复 DAG |
| `clear_task_instances` | 清除任务实例让 scheduler 重跑（UI 里的 Clear）。**默认 dry run**，只列出会被清除的任务，确认后才执行 |

### 参数约定

- **时间参数**（`since` / `until` 等）：可以写 `today`、`yesterday`、`6h`（6 小时前）、`2d`、`2026-12-15`（当天 0 点）或完整时间。日期和"今天"按 `MAIRFLOW_TIMEZONE` 理解。Airflow 内部用 UTC，返回的时间已换算成这个时区并带偏移，如 `2026-12-15T09:12:03+08:00`。
- **时间段筛选的依据**：`list_dag_runs` / `list_task_instances` 按运行的到期或触发时间（`run_after`）；`get_failure_report` 按失败发生的时间（结束时间）。
- **翻页**：Airflow 每页最多返回 100 条，列表工具会自动取够 `limit` 条；还有更多时返回 `next_offset`，作为 `offset` 传入即可继续获取。

## 配置参考

| 变量 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `AIRFLOW_BASE_URL` | 是 | | Airflow 地址，如 `https://airflow.example.com`（末尾带 `/api/v2` 也可以） |
| `AIRFLOW_USERNAME` / `AIRFLOW_PASSWORD` | 否 | | 账号密码，必须同时配置 |
| `AIRFLOW_TOKEN` | 否 | | Airflow 令牌，见[认证方式](#认证方式) |
| `MAIRFLOW_READ_ONLY` | 否 | `false` | `true` 时只提供查看类工具 |
| `MAIRFLOW_TIMEZONE` | 否 | 本机时区 | 如 `Asia/Shanghai`，决定"今天"等时间参数的含义和返回时间的显示 |
| `AIRFLOW_VERIFY_SSL` | 否 | `true` | 是否校验 HTTPS 证书 |
| `AIRFLOW_TIMEOUT` | 否 | `30` | 单次请求超时（秒） |

远程部署（HTTP 模式）专用的 `MAIRFLOW_MCP_TOKEN`、`MAIRFLOW_ALLOWED_HOSTS` 及命令行参数见[远程部署文档](docs/remote-deployment.md)。

## 升级与固定版本

- 上面的配置跟随 `main` 分支：重启客户端时，`uvx` 会自动拉取最新代码。
- 重启后还是旧版本：在终端执行一次下面的命令强制刷新，然后再重启客户端。

  ```bash
  uvx --refresh --from git+https://github.com/xibbbbb22-max/mairflow-mcp mairflow-mcp --version
  ```

- **固定版本**（推荐长期使用）：在地址后加提交号，如 `git+https://github.com/xibbbbb22-max/mairflow-mcp@<提交号>`。版本不会意外变化，启动更快，GitHub 访问不了时也能启动；想升级时改提交号即可。

## 远程部署

想让团队共用一个服务、不在每台电脑上配置 Airflow 账号时，可以把 MCP 部署成 HTTP 服务，客户端通过 `https://<域名>/mcp` 连接。带令牌鉴权和健康检查，默认无状态，经过公司网关也没问题。

服务器启动、域名转发（包括和 Airflow 共用一个域名、用 nginx 按路径分流）、systemd 常驻、客户端配置，见 **[docs/remote-deployment.md](docs/remote-deployment.md)**。

## 常见问题

**提示 401 / rejected AIRFLOW_TOKEN**：只配置了 `AIRFLOW_TOKEN`，令牌过期了。换新令牌，或者改用账号密码（见[认证方式](#认证方式)）。

**客户端提示 MCP 启动失败或超时**：首次启动要下载依赖，把 Codex 的 `startup_timeout_sec` 调大，或者先在终端执行一次 `uvx --from git+https://github.com/xibbbbb22-max/mairflow-mcp mairflow-mcp --version`，把依赖提前下好。

**报 `AIRFLOW_USERNAME and AIRFLOW_PASSWORD must be set together`**：账号和密码只配了一个。用钥匙串时，多半是钥匙串读取失败，按[钥匙串第 2 步](#把密码存进-macos-钥匙串)检查。

**钥匙串报 `could not be found`**：密码存在 iCloud 钥匙串（「密码」App）里，命令行读不到，按第 1 步单独存一份。

**"今天"的范围不对**：设置 `MAIRFLOW_TIMEZONE`，如 `Asia/Shanghai`。返回结果里的 `window` 字段会显示实际使用的时间范围。

**列表结果不完整**：结果里有 `next_offset` 时说明还有更多，让 AI 继续获取即可。看一次运行的全貌，直接用 `get_dag_run_summary`。

**远程部署返回 421 Invalid Host header**：见[远程部署文档](docs/remote-deployment.md)中关于 `--allowed-host` 的说明。

## 开发

```bash
git clone https://github.com/xibbbbb22-max/mairflow-mcp.git
cd mairflow-mcp
uv sync
uv run pytest
uv run ruff check . && uv run ruff format --check .
```

测试通过 `httpx.MockTransport` 模拟 Airflow API，并用 MCP SDK 的进程内 `Client` 调用工具，不需要真实的 Airflow 环境。

```
src/mairflow_mcp/
├── __main__.py     # 命令行入口（stdio / streamable-http）
├── config.py       # 环境变量配置
├── client.py       # Airflow REST API v2 异步客户端（JWT 获取与自动续期、自动翻页）
├── server.py       # MCP 工具定义
├── formatting.py   # 精简 API 返回、渲染日志与任务详情、运行概览、失败报告
├── times.py        # 时间参数解析与时区
└── http.py         # HTTP 模式：令牌鉴权、Host 校验、/healthz
```
