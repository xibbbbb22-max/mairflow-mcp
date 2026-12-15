# mairflow-mcp

面向 **Apache Airflow 3.x** 的 [MCP](https://modelcontextprotocol.io) 服务器，让 Claude 等 AI 助手可以通过 Airflow REST API v2 查看 DAG、触发运行、排查失败任务、读取日志。

- 接口按 Airflow **3.3.1** 的 OpenAPI 规范实现（`/api/v2`，JWT 认证）
- 基于 MCP Python SDK 2.x（`MCPServer`）
- 日志按 Airflow UI 的方式渲染，结构化日志中的异常堆栈（`error_detail`）会还原成标准的 Python traceback
- 自动翻页：Airflow 每页最多返回 100 条（`[api] maximum_page_limit`），列表类工具会自动取够 `limit` 条，剩余部分通过返回的 `next_offset` 继续获取
- 支持只读模式，写操作（触发、暂停、清除重跑）可以整体关闭

> 不支持 Airflow 2.x（`/api/v1`、Basic Auth）。

## 工具列表

| 工具 | 类型 | 说明 |
| --- | --- | --- |
| `get_health` | 只读 | Airflow 版本，以及元数据库、scheduler、triggerer、dag processor 的健康状态 |
| `list_dags` | 只读 | 列出 DAG，可按 dag_id 模糊匹配、标签、是否暂停、最近一次运行状态过滤 |
| `get_dag` | 只读 | 单个 DAG 的详细信息（调度、参数、负责人、文件位置、文档等） |
| `list_dag_tasks` | 只读 | DAG 当前上线版本（最新解析版本）中定义的全部任务：算子、下游依赖、非默认配置（重试、资源池、触发规则、超时），不需要有运行记录；可按任务名过滤 |
| `get_failure_report` | 只读 | **早上巡检，一次调用**：某个时间段内（默认今天）所有 DAG 中当前仍处于失败、等待重试、上游失败的运行和任务，按 DAG 分组、最严重的排前面；已经重跑成功的不算 |
| `list_dag_runs` | 只读 | 列出 DAG 运行记录，默认按最新排序；`dag_id` 传 `~` 可查看所有 DAG 的运行；`since` / `until` 按运行的到期或触发时间筛选 |
| `get_dag_run_summary` | 只读 | **一次调用看清一次运行**：自动选中当前运行（没有运行中的就选最近一次），读取全部任务实例，返回进度、各状态数量，以及正在运行（含已运行时长）、失败、重试、等待中的任务 |
| `get_dag_run` | 只读 | 单次运行的详情（conf、数据区间、DAG 版本等） |
| `list_task_instances` | 只读 | 任务实例列表：某次运行的，某个 DAG 所有运行的（`dag_run_id` 默认 `~`），或所有 DAG 的（`dag_id` 传 `~`）；可按状态、任务名、时间段筛选 |
| `get_task_instance` | 只读 | 单个任务实例详情：状态、尝试次数、耗时、资源池/队列/机器，**渲染后的模板字段**（实际执行的 SQL、命令，分区日期已填好）；任务还没跑时给出**卡住的原因**（资源池满、上游未完成、等待重试及下次重试时间等） |
| `get_task_logs` | 只读 | 任务日志（默认最近一次尝试，返回末尾 N 行），可用 `contains` 只看包含关键词的日志条目（如 `error`），带堆栈的条目整条保留 |
| `list_import_errors` | 只读 | 解析失败的 DAG 文件及其堆栈（排查"DAG 不见了"） |
| `get_dag_source` | 只读 | DAG 源码，带行号（与报错堆栈中的行号对应），可只看指定行范围 |
| `list_pools` | 只读 | 资源池的槽位占用，标出已满的池（大量任务排队时排查） |
| `trigger_dag_run` | 写 | 触发一次新的 DAG 运行，可传 `conf` |
| `pause_dag` / `unpause_dag` | 写 | 暂停 / 恢复 DAG |
| `clear_task_instances` | 写 | 清除任务实例让 scheduler 重跑（即 UI 里的 Clear）。**默认 dry run**，只返回会被清除的任务 |

## 安装与运行

需要 Python ≥ 3.10，推荐使用 [uv](https://docs.astral.sh/uv/)。

直接从 GitHub 运行（无需 clone）：

```bash
AIRFLOW_BASE_URL=http://localhost:8080 \
AIRFLOW_USERNAME=admin \
AIRFLOW_PASSWORD=admin \
uvx --from git+https://github.com/xibbbbb22-max/mairflow-mcp mairflow-mcp
```

或者本地开发：

```bash
git clone https://github.com/xibbbbb22-max/mairflow-mcp.git
cd mairflow-mcp
uv sync
uv run mairflow-mcp --help
```

默认使用 stdio 传输，由 MCP 客户端在本机启动。要部署成团队共用的远程服务，见下文[远程部署](#远程部署http-模式)。

## 配置

全部通过环境变量配置：

| 变量 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `AIRFLOW_BASE_URL` | 是 | | Airflow API server 地址，如 `http://localhost:8080`（末尾带 `/api/v2` 也可以） |
| `AIRFLOW_USERNAME` | 否 | | 用户名，与密码一起用于 `POST /auth/token` 换取 JWT |
| `AIRFLOW_PASSWORD` | 否 | | 密码 |
| `AIRFLOW_TOKEN` | 否 | | 直接使用已有的 JWT（不配置用户名密码时，过期后无法自动续期） |
| `AIRFLOW_VERIFY_SSL` | 否 | `true` | 是否校验 HTTPS 证书 |
| `AIRFLOW_TIMEOUT` | 否 | `30` | 请求超时（秒） |
| `MAIRFLOW_READ_ONLY` | 否 | `false` | 设为 `true` 时只注册只读工具 |
| `MAIRFLOW_MCP_TOKEN` | HTTP 模式必填 | | 客户端连接 HTTP 服务用的令牌，可用逗号分隔多个 |
| `MAIRFLOW_TIMEZONE` | 否 | 本机时区 | 时间参数中"今天""昨天"、日期的解释时区，以及返回时间的显示时区，如 `Asia/Shanghai`。Airflow 内部是 UTC，返回的时间都带时区偏移 |
| `MAIRFLOW_ALLOWED_HOSTS` | 否 | | 通过反向代理访问时使用的域名，逗号分隔（同 `--allowed-host`） |

### 认证说明

Airflow 3 的公共 API 使用 JWT：本服务用用户名密码调用 `POST /auth/token` 获取 token，并以 `Authorization: Bearer <token>` 访问 `/api/v2`。token 过期（返回 401）时会自动重新登录并重试一次。Simple auth manager 和 FAB auth manager 都提供 `/auth/token`。

如果三者都不配置，会尝试 `GET /auth/token`，这只在 Airflow 开启 `simple_auth_manager_all_admins = True`（本地开发）时可用。

### 使用令牌（token）登录

不想在配置里放密码，或者 Airflow 用 SSO 登录、账号密码换不到 token 时，可以直接提供 token：

```bash
claude mcp add airflow \
  --env AIRFLOW_BASE_URL=https://airflow.example.com \
  --env AIRFLOW_TOKEN=<你的 token> \
  -- uvx --from git+https://github.com/xibbbbb22-max/mairflow-mcp mairflow-mcp
```

token 会以 `Authorization: Bearer <token>` 发送，所以任何 Airflow API 认可的 Bearer token 都可以用。

获取 token 的一种方式：

```bash
curl -X POST https://airflow.example.com/auth/token \
  -H 'Content-Type: application/json' \
  -d '{"username": "admin", "password": "admin"}'
# 返回 {"access_token": "..."}
```

注意：Airflow 签发的 token 默认 24 小时后过期（`[api_auth] jwt_expiration_time`）。只配置 `AIRFLOW_TOKEN` 时，过期后工具会提示 token 已被拒绝，需要换新 token；如果同时配置了 `AIRFLOW_USERNAME` / `AIRFLOW_PASSWORD`，会先使用 `AIRFLOW_TOKEN`，过期后自动用账号密码续期。

建议为 MCP 单独创建一个账号，并按需授予最小权限；只想让 AI 查看时，开启 `MAIRFLOW_READ_ONLY=true`。

## 接入 MCP 客户端

### Claude Code

```bash
claude mcp add airflow \
  --env AIRFLOW_BASE_URL=http://localhost:8080 \
  --env AIRFLOW_USERNAME=admin \
  --env AIRFLOW_PASSWORD=admin \
  -- uvx --from git+https://github.com/xibbbbb22-max/mairflow-mcp mairflow-mcp
```

### Claude Desktop 及其他使用 JSON 配置的客户端

```json
{
  "mcpServers": {
    "airflow": {
      "command": "uvx",
      "args": ["--from", "git+https://github.com/xibbbbb22-max/mairflow-mcp", "mairflow-mcp"],
      "env": {
        "AIRFLOW_BASE_URL": "http://localhost:8080",
        "AIRFLOW_USERNAME": "admin",
        "AIRFLOW_PASSWORD": "admin",
        "MAIRFLOW_READ_ONLY": "false"
      }
    }
  }
}
```

### Codex

在 `~/.codex/config.toml` 中添加：

```toml
[mcp_servers.mai-airflow]
command = "uvx"
args = ["--from", "git+https://github.com/xibbbbb22-max/mairflow-mcp", "mairflow-mcp"]
startup_timeout_sec = 120

[mcp_servers.mai-airflow.env]
AIRFLOW_BASE_URL = "https://airflow.example.com"
AIRFLOW_USERNAME = "<账号>"
AIRFLOW_PASSWORD = "<密码>"
MAIRFLOW_READ_ONLY = "true"
```

- `startup_timeout_sec`：首次启动或升级后要下载依赖，Codex 默认的 30 秒启动超时在网络较慢时可能不够
- 需要写操作时把 `MAIRFLOW_READ_ONLY` 改为 `"false"`，并让 Codex 在每次调用写操作前征求确认：

```toml
[mcp_servers.mai-airflow.tools.trigger_dag_run]
approval_mode = "prompt"

[mcp_servers.mai-airflow.tools.clear_task_instances]
approval_mode = "prompt"

[mcp_servers.mai-airflow.tools.pause_dag]
approval_mode = "prompt"

[mcp_servers.mai-airflow.tools.unpause_dag]
approval_mode = "prompt"
```

- 想固定版本（不随 `main` 更新、离线也能启动），把地址改成 `git+https://github.com/xibbbbb22-max/mairflow-mcp@<提交号>`

### 长期使用：密码存进 macOS 钥匙串（推荐）

只配置 `AIRFLOW_TOKEN` 时，令牌默认 24 小时过期，过期后需要手动更换；配置账号密码后，令牌过期会自动重新登录，无需处理。为了不把密码明文写在配置文件里，可以把它存进 macOS 钥匙串，启动时再读取。

**1. 存入本地钥匙串**（按提示输入两次密码，输入时不显示）：

```bash
security add-generic-password -a <账号> -s mai-airflow-mcp -w
```

> 「密码」App 或 Safari 保存的网站密码通常同步在 iCloud 钥匙串中，`security` 命令读取不到（报 `could not be found`），所以需要单独存一份。以后修改了 Airflow 密码，在上面的命令中加 `-U` 重新执行一次以覆盖。

**2. 确认能读出**（打印 `ok` 即可；如弹窗询问是否允许访问，选「始终允许」，否则 Codex 在后台启动时会卡在弹窗上）：

```bash
security find-generic-password -s mai-airflow-mcp -w >/dev/null && echo ok
```

**3. 确认账号能用密码换取 API 令牌**（返回 `201` 即可；返回 401/403 通常说明该账号只能 SSO 登录，需要找管理员开一个用密码登录的专用账号）：

```bash
curl -s -o /dev/null -w '%{http_code}\n' -X POST https://airflow.example.com/auth/token -H 'Content-Type: application/json' -d "{\"username\":\"<账号>\",\"password\":\"$(security find-generic-password -s mai-airflow-mcp -w)\"}"
```

**4. Codex 配置**：通过 `/bin/sh` 先从钥匙串读出密码再启动服务，配置文件里不出现密码：

```toml
[mcp_servers.mai-airflow]
command = "/bin/sh"
args = ["-c", "AIRFLOW_PASSWORD=\"$(security find-generic-password -s mai-airflow-mcp -w)\" exec uvx --from git+https://github.com/xibbbbb22-max/mairflow-mcp mairflow-mcp"]
startup_timeout_sec = 120

[mcp_servers.mai-airflow.env]
AIRFLOW_BASE_URL = "https://airflow.example.com"
AIRFLOW_USERNAME = "<账号>"
MAIRFLOW_READ_ONLY = "true"
```

重启 Codex 后调用一次 `get_health` 验证。如果读取钥匙串失败，服务会报 `AIRFLOW_USERNAME and AIRFLOW_PASSWORD must be set together` 并拒绝启动，回到第 2 步检查即可。

建议为 MCP 使用专用的低权限账号：用个人账号时，Airflow 审计日志里无法区分人工操作和 AI 操作。

## 远程部署（HTTP 模式）

以 Streamable HTTP 方式运行后，客户端通过网址连接（`http://<域名>/mcp`），不需要在本机安装任何东西。下文用 `airflow.example.com` 代表你的域名、`10.0.0.10` 代表服务器内网 IP。

### 1. 在服务器上启动

服务器需要装好 [uv](https://docs.astral.sh/uv/)，并且能访问 Airflow。

```bash
export AIRFLOW_BASE_URL=http://<airflow地址>:8080
export AIRFLOW_USERNAME=<airflow账号>
export AIRFLOW_PASSWORD=<airflow密码>
export MAIRFLOW_MCP_TOKEN=$(openssl rand -hex 32)   # 客户端连接用的令牌，记下来
echo $MAIRFLOW_MCP_TOKEN

uvx --from git+https://github.com/xibbbbb22-max/mairflow-mcp mairflow-mcp \
  --transport streamable-http --host 0.0.0.0 --port 8090
```

- MCP 地址为 `/mcp`，健康检查为 `/healthz`（无需令牌，可给网关或负载均衡用）
- 所有 MCP 请求都必须带 `Authorization: Bearer <令牌>`，否则返回 401。不设置 `MAIRFLOW_MCP_TOKEN` 时服务拒绝启动（确实不需要认证时可加 `--no-auth`）
- `MAIRFLOW_MCP_TOKEN` 可以用逗号分隔多个令牌，比如每人一个；删掉某个令牌并重启服务即可撤销
- 默认是无状态模式：每个请求直接返回普通 JSON，不保持会话、不使用流式长连接，所以经过会缓冲或掐断长连接的网关也没问题，服务重启也不影响已连接的客户端。需要 SSE 流式响应和会话时加 `--stateful`
- 上面的地址跟随 `main` 分支，服务重启时会拉取最新代码。想固定版本，在 GitHub 上为某次提交创建标签（Releases → Draft a new release，比如 `v0.5.0`），然后把地址改成 `git+https://github.com/xibbbbb22-max/mairflow-mcp@v0.5.0`

### 2. 让域名访问到服务

**方式 A：给 MCP 单独的域名或端口。** 网关把域名直接转发到 `10.0.0.10:8090` 即可，服务按上面的命令监听 `0.0.0.0`。

**方式 B：和 Airflow 共用一个入口，用 nginx 按路径分流。** 适用于域名已经转发到 Airflow 所在的 `10.0.0.10:8080`、又不方便改网关的情况：

```
网关 → 10.0.0.10:8080 (nginx) ─┬─ /mcp、/healthz → 127.0.0.1:8090 (mairflow-mcp)
                               └─ 其余所有路径    → 127.0.0.1:8080 (Airflow api-server)
```

1. MCP 只监听本机：启动命令改为 `--host 127.0.0.1 --port 8090`。
2. Airflow api-server 改为只监听本机，端口不变，把对外的 `10.0.0.10:8080` 让给 nginx。任选一种方式：
   - `airflow.cfg` 的 `[api]` 段设置 `host = 127.0.0.1`
   - 或环境变量 `AIRFLOW__API__HOST=127.0.0.1`
   - 或启动参数 `airflow api-server --host 127.0.0.1`
   - Docker 部署则把端口映射改为 `127.0.0.1:8080:8080`

   本机上通过 `localhost:8080` 访问 Airflow 的组件（比如任务执行时调用的 Execution API）不受影响；其他机器经由 nginx 访问，所有路径原样转发。
3. nginx 配置（例如 `/etc/nginx/conf.d/airflow-mcp.conf`）：

```nginx
server {
    listen 10.0.0.10:8080;

    # Airflow 的接口（任务日志、XCom 等）可能有较大的请求体，不使用 nginx 默认的 1MB 上限
    client_max_body_size 0;

    proxy_http_version 1.1;
    proxy_buffering off;        # Airflow 日志等接口会流式返回
    proxy_read_timeout 3600s;
    proxy_send_timeout 3600s;

    # MCP：Host 保持 nginx 默认值（127.0.0.1:8090），
    # 只监听 127.0.0.1 的 mairflow-mcp 只接受本机 Host 头
    location = /mcp {
        proxy_pass http://127.0.0.1:8090;
    }

    location = /healthz {
        proxy_pass http://127.0.0.1:8090;
    }

    # Airflow：原样传递网关发来的 Host 头，其余请求头默认透传
    location / {
        proxy_pass http://127.0.0.1:8080;
        proxy_set_header Host $http_host;
    }
}
```

4. 切换顺序：先启动 MCP 并确认 `curl http://127.0.0.1:8090/healthz` 正常 → `nginx -t` 检查配置 → 重启 Airflow api-server 使其只监听 127.0.0.1 → 启动或重载 nginx（Airflow 释放对外地址前，nginx 无法绑定）。回滚时停掉 nginx、把 Airflow 的 host 改回 `0.0.0.0` 再重启即可。
5. 检查：`curl http://airflow.example.com/healthz` 返回 MCP 的 `{"status":"ok",...}`；浏览器打开 `http://airflow.example.com/` 仍是 Airflow 页面。

如果反向代理会把原始域名作为 Host 头传给只监听本机的 MCP，需要用 `--allowed-host airflow.example.com` 放行这个域名，否则请求会因 Host 头不符返回 421。上面的 nginx 配置没有转发原始 Host，所以不需要。

### 3. 用 systemd 常驻运行（示例）

把环境变量写进 `/etc/mairflow-mcp.env`（权限设为 600）：

```bash
AIRFLOW_BASE_URL=http://<airflow地址>:8080
AIRFLOW_USERNAME=<airflow账号>
AIRFLOW_PASSWORD=<airflow密码>
MAIRFLOW_MCP_TOKEN=<令牌>
```

`/etc/systemd/system/mairflow-mcp.service`（`uvx` 路径用 `which uvx` 查看）：

```ini
[Unit]
Description=mairflow-mcp
After=network-online.target

[Service]
EnvironmentFile=/etc/mairflow-mcp.env
ExecStart=/usr/local/bin/uvx --from git+https://github.com/xibbbbb22-max/mairflow-mcp mairflow-mcp --transport streamable-http --host 0.0.0.0 --port 8090
Restart=on-failure

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now mairflow-mcp
```

### 4. 客户端连接

**Codex**：先在环境变量里放好令牌，再添加服务器：

```bash
export MAI_AIRFLOW_MCP_TOKEN=<令牌>
codex mcp add mai-airflow --url http://airflow.example.com/mcp --bearer-token-env-var MAI_AIRFLOW_MCP_TOKEN
```

等价的 `~/.codex/config.toml` 配置：

```toml
[mcp_servers.mai-airflow]
url = "http://airflow.example.com/mcp"
bearer_token_env_var = "MAI_AIRFLOW_MCP_TOKEN"
```

如果 Codex 桌面版读不到这个环境变量，可以把请求头直接写进配置（令牌会以明文保存在配置文件里）：

```toml
[mcp_servers.mai-airflow]
url = "http://airflow.example.com/mcp"
http_headers = { Authorization = "Bearer <令牌>" }
```

**Claude Code**：

```bash
claude mcp add --transport http mai-airflow http://airflow.example.com/mcp \
  --header "Authorization: Bearer <令牌>"
```

### 注意事项

- 所有使用者共用服务器上配置的那个 Airflow 账号，Airflow 审计日志里看到的都是这个账号。只想让大家查看时，在服务端加 `MAIRFLOW_READ_ONLY=true`
- 令牌在 HTTP 明文中传输。只在内网使用问题不大；如果网关支持 HTTPS，建议改用 `https://` 地址

## 使用示例

可以直接用自然语言提问，例如：

- "今天有哪些任务失败了？"（`get_failure_report`，一次调用覆盖所有 DAG）
- "`load_orders` 为什么一直在排队？"（`get_task_instance` 给出原因，必要时配合 `list_pools`）
- "`load_orders` 昨天实际跑的 SQL 是什么？"（`get_task_instance` 的渲染后模板字段）
- "看看 `hive_dw_daily` 当前运行的任务情况"（一次 `get_dag_run_summary` 调用即可，任务再多也不需要反复查询）
- "列出所有带 `prod` 标签、最近一次运行失败的 DAG"
- "`etl_daily` 昨天那次运行为什么失败？把出错任务的日志贴出来"
- "为什么我的 `sales_report` DAG 在列表里看不到？"（会用到 `list_import_errors`）
- "把 `etl_daily` 最近一次失败运行里失败的任务重跑一下"（先 dry run 列出会被清除的任务，确认后再执行）

## 开发

```bash
uv sync
uv run pytest
uv run ruff check . && uv run ruff format --check .
```

测试通过 `httpx.MockTransport` 模拟 Airflow API，并用 MCP SDK 的进程内 `Client` 调用工具，不需要真实的 Airflow 环境。

项目结构：

```
src/mairflow_mcp/
├── __main__.py     # 命令行入口（stdio / streamable-http）
├── config.py       # 环境变量配置
├── client.py       # Airflow REST API v2 异步客户端（JWT 获取与自动续期）
├── formatting.py   # 精简 API 返回、渲染结构化日志、运行概览
├── http.py         # HTTP 模式：令牌鉴权、Host 校验、/healthz
└── server.py       # MCP 工具定义
```
