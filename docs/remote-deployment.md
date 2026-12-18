# 远程部署（HTTP 模式）

[← 返回 README](../README.md)

以 Streamable HTTP 方式运行后，客户端通过网址连接（`http://<域名>/mcp`），不需要在本机安装任何东西。适合团队多人共用：Airflow 账号只配置在服务器上，每人发一个 MCP 访问令牌即可。下文用 `airflow.example.com` 代表你的域名、`10.0.0.10` 代表服务器内网 IP。

## 1. 在服务器上启动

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

## 2. 让域名访问到服务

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

## 3. 用 systemd 常驻运行（示例）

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

## 4. 客户端连接

**Codex**：先在环境变量里放好令牌，再添加服务器：

```bash
export AIRFLOW_MCP_TOKEN=<令牌>
codex mcp add airflow --url http://airflow.example.com/mcp --bearer-token-env-var AIRFLOW_MCP_TOKEN
```

等价的 `~/.codex/config.toml` 配置：

```toml
[mcp_servers.airflow]
url = "http://airflow.example.com/mcp"
bearer_token_env_var = "AIRFLOW_MCP_TOKEN"
```

如果 Codex 桌面版读不到这个环境变量，可以把请求头直接写进配置（令牌会以明文保存在配置文件里）：

```toml
[mcp_servers.airflow]
url = "http://airflow.example.com/mcp"
http_headers = { Authorization = "Bearer <令牌>" }
```

**Claude Code**：

```bash
claude mcp add --transport http airflow http://airflow.example.com/mcp \
  --header "Authorization: Bearer <令牌>"
```

## 注意事项

- 所有使用者共用服务器上配置的那个 Airflow 账号，Airflow 审计日志里看到的都是这个账号。只想让大家查看时，在服务端加 `MAIRFLOW_READ_ONLY=true`
- 令牌在 HTTP 明文中传输。只在内网使用问题不大；如果网关支持 HTTPS，建议改用 `https://` 地址
