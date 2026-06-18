# 把 ClawWork 部署到一个新项目

这份文档假设你要在**新服务器**上跑一个**新 IM 上层**的 ClawWork
实例，复用 B v2 自管 history + Hermes 后端架构。

## 0. 架构鸟瞰

```
用户消息 → <你的 IM/HTTP 上层> → ClawWork (端口 5003+) → Hermes (端口 8642+)
                                     ↓
                            SQLite: managed_conversation_history
                                    conversation_summary
```

一套部署 = 一对 ClawWork + Hermes。多项目就多起几对，端口/数据目录隔离即可。

## 1. 准备

服务器最小要求：
- Ubuntu 22+ / Python 3.12+ / Docker & docker compose
- 一个 Moonshot API key（Summary LLM 用，kimi-k2.6）
- 一个 IM 平台的 App credentials（飞书 / 钉钉 / 企微 / 自定义）

## 2. 装 Hermes Agent

ClawWork 连 Hermes 是 HTTP，Hermes 放哪儿都行（同机 / 异机均可）。

```bash
# 1) clone + 装依赖
git clone https://github.com/NousResearch/hermes-agent.git ~/hermes-agent
cd ~/hermes-agent
python3.12 -m venv venv && ./venv/bin/pip install -e .

# 2) 准备 HERMES_HOME
mkdir -p ~/.hermes-<projname>/{sessions,logs}
cp config.yaml.example ~/.hermes-<projname>/config.yaml
# 编辑 config.yaml：主模型建议 kimi-k2.6
cp .env.example ~/.hermes-<projname>/.env
# 编辑 .env：KIMI_API_KEY / API_SERVER_ENABLED=true / HERMES_GATEWAY_TOKEN

# 3) 应用 ClawWork 的 patch（必须）
bash /path/to/clawwork/hermes-patches/apply.sh ~/hermes-agent
# 幂等，已打过会跳过

# 4) 启动（单次）
HERMES_HOME=~/.hermes-<projname> ~/hermes-agent/venv/bin/hermes gateway run
# 生产用 systemd user unit / nohup 托管
```

验证：`curl -s http://127.0.0.1:8642/health`

## 3. 装 ClawWork

```bash
git clone <clawwork-repo> ~/clawwork-<projname>
cd ~/clawwork-<projname>

# 1) 配置
cp .env.template .env.<projname>
# 编辑 .env.<projname> 按分组填（见下面 "关键 env"）

# 2) Docker build + up
docker compose --env-file .env.<projname> -p clawwork-<projname> up -d --build

# 3) 验证
curl -s http://127.0.0.1:${API_PORT}/health
# 期望：{"status":"ok"}
docker logs clawwork-<projname> | tail
```

### 关键 env

| 变量 | 说明 |
|---|---|
| `PROJECT_NAME` | 本项目名（compose 容器/卷前缀） |
| `API_PORT` | ClawWork HTTP 端口（多项目要错开） |
| `DATABASE_URL` | 默认 SQLite；一般不用改 |
| `CHANNELS_ENABLED` | **核心切换点**：`feishu` / `dingtalk` / `wecom_app` / 或自己写的 |
| `HERMES_GATEWAY_URL` | Hermes 地址；Docker 容器外→`http://host.docker.internal:8642` |
| `HERMES_GATEWAY_TOKEN` | 和 Hermes .env 对齐 |
| `USE_MANAGED_HISTORY` | 建议保持 `true` |
| `MANAGED_HISTORY_TAIL` | 120（生产推荐） |
| `SUMMARY_LLM_API_KEY` | Moonshot key |
| `SUMMARY_LLM_MODEL` | `kimi-k2.6` |
| `ADMIN_OPEN_IDS` | 逗号分隔；决定走主 Hermes 还是 contact Hermes |
| `<CHANNEL>_*` | 对应 channel 的 App credentials |

## 4. 写新 channel

如果 `CHANNELS_ENABLED` 里的 channel 还不存在（例如自有 Web 聊天），新写一个：

```bash
cp clawwork/channels/_template.py clawwork/channels/<your>.py
# 按注释实现 register(app) 入站 + _send_to_user 出站
```

契约：
- 模块暴露 `async def register(app: FastAPI) -> None`
- 可选 `async def shutdown() -> None`
- 入站拿到 `(user_id, chat_id, text)` → 调 `HermesBackend().call(...)`
- 出站把返回的 reply 发回去

完整示例：`clawwork/channels/feishu_ws.py`（WS 模式）/
`clawwork/channels/_template.py`（HTTP webhook 模式）

## 5. 验证 B v2 端到端

按下面 6 点打勾:
1. SQLite 自动建表（`managed_conversation_history` / `conversation_summary`）
2. 一轮简单对话入库，`seq_no` 从 1 开始
3. 触发 tool_call 的对话，看 assistant 行的 `tool_calls` 列是 JSON 结构不是文本
4. 发送 `/new`，两张表对应 `conversation_key` 清零
5. 累计到 `MANAGED_HISTORY_TAIL + SUMMARY_REGEN_MIN_NEW` 条后，
   `conversation_summary` 出现一行，`covers_seq_max` 正确
6. Hermes 日志没有 `tool_call_id not found` 错

```bash
# DB 直接看
docker exec -it clawwork-<projname> python - <<'PY'
import sqlite3
c = sqlite3.connect('/app/clawwork.db')
for r in c.execute('SELECT conversation_key, COUNT(*) FROM managed_conversation_history GROUP BY conversation_key'):
    print(r)
PY
```

## 6. 多项目同机部署

```bash
# 项目 A
docker compose --env-file .env.proj-a -p clawwork-a up -d
# 项目 B（.env 里 API_PORT / HERMES_GATEWAY_URL / CHANNELS_ENABLED 全换）
docker compose --env-file .env.proj-b -p clawwork-b up -d
```

每个项目：
- 独立 SQLite (`./clawwork-${PROJECT_NAME}.db`)
- 独立端口（`API_PORT` 错开）
- 独立 Hermes 实例（`HERMES_HOME`/端口/systemd unit 都要改名）

## 7. Hermes 升级

1. `git pull` 升级 Hermes
2. 重跑 `bash clawwork/hermes-patches/apply.sh`
3. 如果提示"没找到待替换的代码块"：
   - 情况 A：上游已合等价改动 → 直接用，不需要 patch
   - 情况 B：上游改了代码结构 → 更新 `apply.sh` 里的 OLD/NEW 字符串

**Q: 配了 mcp_servers 但 LLM 不真调工具，只用文字"叙述"调用**

Hermes 把 `mcp` 当 optional 依赖，默认 venv 里**没装**。日志里会有：
```
DEBUG tools.mcp_tool: mcp package not installed -- MCP tool support disabled
```
修复（uv venv 用 `uv pip` 不能直接 `pip`）：
```bash
cd ~/hermes-agent && uv pip install mcp
systemctl --user restart hermes-<projname>
```
触发一次请求后 `ps -ef | grep mcp` 应该看到 stdio 子进程拉起。

## 常见问题

**Q: Hermes 日志出现 "Failed to generate context summary: Request timed out"**

那是 Hermes 内部的 context_compressor 超时，跟 ClawWork B v2 无关。
可忽略，Hermes 会自己重试。ClawWork 的 summary 走独立 path 不受影响。

**Q: ClawWork 返回 "我暂时无法回答这个问题"**

多半是 `truncation:"auto"` 没关干净（检查所有调 /v1/responses 的地方）。
B v2 架构下**绝对不要**传 `truncation:"auto"`。

**Q: 模型开始输出 `[调用工具 X] {...}` 文本而不真正调工具**

Hermes patch 没生效。用 `grep -F "Haitang patch" $HERMES/gateway/platforms/api_server.py` 验证。
