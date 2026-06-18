# ClawWork 工作区说明

ClawWork 是一个把企业 IM 消息接入 Agent 的工作流服务。它位于用户、飞书/企业微信/钉钉等消息渠道、OpenClaw 或 Hermes Agent 后端、业务脚本和任务看板之间，负责接收消息、识别意图、管理会话上下文、调用 Agent、跟踪任务状态，并把结果回发到对应渠道。

一句话概括：ClawWork 是一个“企业 IM Agent 中台”，用 FastAPI 做入口，用 SQLAlchemy 存任务和会话状态，用可插拔 channel 接不同 IM，用 OpenClaw/Hermes 做智能体执行层，并提供一个 React 任务看板查看任务进度。

## 输入是什么

ClawWork 的输入主要来自以下几类：

1. IM 用户消息
   - 飞书长连接事件：文本、群聊 @bot、图片、文件。
   - 企业微信自建应用回调：文本、菜单事件、文件上传、图片缓存、任务卡片事件。
   - 企业微信客服回调：客服消息事件。
   - 钉钉 Stream 机器人消息：文本、文件、图片以及部分业务场景消息。

2. HTTP API 调用
   - `/internal/provision`：外部系统预创建用户 OpenClaw 实例。
   - `/internal/send`：Hermes 或外部 Agent 主动请求 ClawWork 代发 IM 消息、文件、图片。
   - `/internal/job-done`：异步 worker 完成后回调 ClawWork，触发 Agent 继续处理并通知用户。
   - `/internal/conversation/history/append`：外部系统把旁路消息追加进 ClawWork 自管会话历史。
   - `/api/taskboard-token`：生成任务看板 JWT。
   - `/api/tasks`、`/api/tasks/{id}`：任务看板读取任务列表和详情。

3. 文件和图片
   - 飞书、企业微信、钉钉渠道会把用户上传的图片或文件下载/保存到本地目录，再交给 Agent 或专用 workflow。
   - 企业微信还提供 `/wecom/upload` 页面，用户可以通过临时 token 上传文件。

4. 环境配置
   - `.env` 通过 `clawwork/config.py` 加载，用于配置端口、数据库、Redis、渠道开关、IM 凭证、Agent 后端、Hermes Gateway、OpenClaw Host Service、JWT、内部 API token、历史摘要模型等。

## 输出是什么

ClawWork 的输出包括：

1. IM 回复
   - 向飞书、企业微信、钉钉回发文本消息。
   - 发送文件、图片、任务卡片或更新卡片状态。
   - 在异步任务完成后主动通知用户并继续让 Agent 整理结果。

2. Agent 调用结果
   - 调用 OpenClaw 或 Hermes 的 `/v1/responses`，得到自然语言回复。
   - Hermes 模式支持 SSE 流式进度、图片输入、多轮历史和工具调用结果。

3. 数据库记录
   - `work_tasks`：记录用户消息对应的任务、状态、输入、结果和渠道。
   - `user_instances`：记录每个用户的 OpenClaw 实例、端口、token、状态。
   - `user_bindings`：记录 IM 用户与业务用户 ID 的绑定。
   - `managed_conversation_history`：保存 ClawWork 自管的多轮对话历史。
   - `conversation_summary`：保存被截断老消息的 LLM 摘要。
   - 其他业务映射表，例如钉钉 Offer 消息映射。

4. 前端任务看板
   - `taskboard/` 是一个 Vite + React 页面，挂载到 `/taskboard`。
   - 用户通过带 JWT 的链接进入，看自己的任务列表、状态和 Agent 回复。

5. 本地文件产物
   - 上传文件、图片、OCR/业务脚本输出文件会落到配置目录，例如 `IMAGE_UPLOAD_DIR`、`FILE_OUTPUTS_DIR`。

## 基本框架

项目主要由以下几层组成：

### 1. FastAPI 服务层

入口是 `clawwork/main.py`。启动时会：

- 初始化数据库表。
- 根据 `CHANNELS_ENABLED` 注册启用的渠道插件。
- 启动 PM 主动跟进定时器。
- 恢复上次运行中断的异步 job 通知。
- 挂载任务 API、内部 API、企业微信回调、上传页面和任务看板静态文件。

核心路由包括：

- `/health`：健康检查。
- `/channels/wecom/callback`：企业微信客服回调。
- `/channels/wecom/app/callback`：企业微信自建应用回调。
- `/wecom/upload`：企业微信上传文件页面。
- `/internal/*`：内部接口。
- `/api/tasks`：任务看板接口。

### 2. Channel 插件层

`clawwork/channels/loader.py` 根据 `CHANNELS_ENABLED` 动态加载 `clawwork/channels/<name>.py`，每个 channel 自己注册路由、长连接或后台任务。

已有渠道包括：

- `feishu`：实际加载 `feishu_ws.py`，负责飞书长连接事件、群聊 @bot、文件/图片缓冲、飞书消息发送和 `/internal/send` 的飞书部分。
- `wecom_app`：企业微信自建应用，负责回调解析、发送文本/文件/图片/卡片、上传链接、任务状态消息、去重锁和用户权限判断。
- `wecom`：企业微信客服通道。
- `wecom_group`：企业微信群发和外部联系人群相关能力。
- `dingtalk`：钉钉 Stream 机器人通道，包含文本、文件、图片识别、排班、Offer 相关业务扩展。

### 3. Agent 后端层

统一接口在 `clawwork/agent/base.py`，上层只调用 `AgentBackend.call()`。

支持两种后端：

- `OpenClawBackend`
  - 通过 `InstanceManager` 为每个用户创建或启动独立 OpenClaw 实例。
  - 调用实例的 `/v1/responses`。
  - 保存最近对话，给 Agent 注入跨会话上下文。

- `HermesBackend`
  - 调用 Hermes Gateway 的 `/v1/responses`，默认使用 SSE 流式。
  - 管理 per-conversation history，可把老消息压缩成摘要。
  - 支持图片转 data URL 传入模型。
  - 支持管理员和普通联系人走不同 Gateway。
  - 对部分敏感字段做审计和拦截。

后端选择由 `AGENT_BACKEND=openclaw|hermes` 控制。

### 4. 实例管理层

`clawwork/instance_manager.py` 负责 OpenClaw per-user 实例：

- 为不同渠道的用户生成 scoped user id，例如 `feishu_xxx`、`wecom_xxx`。
- 通过 `OPENCLAW_HOST_SERVICE_URL` 调用 Host Service 创建、启动、停止实例。
- 自动分配端口 `19001-19999`。
- 把实例信息保存到 `user_instances`。

`clawwork/host_service/` 是宿主机侧的 OpenClaw 实例管理服务相关代码。

### 5. Workflow 层

`clawwork/workflows/dispatcher.py` 负责意图识别和工作流路由。

目前内置两条主要工作流：

- `s1_collection`
  - 管理员触发财报催收。
  - 获取待催收企业列表。
  - 让 Hermes 生成催收话术。
  - 给联系人发送催收消息。
  - 标记催收状态并通知管理员。

- `s2_receive_report`
  - 对接人发送财报图片后触发。
  - 先确认收到，再执行 OCR。
  - 三张表齐全时导入数据库、更新催收状态、通知管理员。
  - 不齐全时让 Hermes 生成补件话术并通知管理员。

没有匹配到专用 workflow 的消息会进入 Agent 自由对话或工具任务。

### 6. 任务和看板层

`clawwork/tasks/service.py` 提供任务创建、状态更新、查询列表和详情。

`clawwork/tasks/router.py` 提供 REST API：

- `GET /api/tasks`
- `GET /api/tasks/{task_id}`

认证通过 `clawwork/auth.py` 的 JWT Bearer token 完成。

`taskboard/` 是前端任务看板：

- `taskboard/src/App.jsx` 展示任务列表、状态筛选、任务详情。
- 每隔几秒轮询任务状态。
- 构建后由 FastAPI 挂载到 `/taskboard`。

### 7. 会话历史和摘要层

Hermes 模式下，ClawWork 可以不依赖 Hermes 自带 conversation，而是自己管理历史：

- `managed_conversation_history` 保存原始消息。
- `conversation_summary` 保存老消息摘要。
- 每次请求只带摘要和最近若干条消息，避免上下文无限增长。
- `summary_worker.py` 异步生成摘要，不阻塞用户请求。

### 8. 异步 job 唤醒层

`clawwork/jobs.py` 用于 worker 完成后唤醒 Agent：

1. Worker 调 `/internal/job-done`。
2. ClawWork 查 `async_jobs` 表，拿到原始请求、调用方、会话 key 和结果。
3. 先给用户发“后台任务已完成，正在整理结果”。
4. 把任务结果作为系统唤醒消息发给 Hermes。
5. 把 Hermes 整理后的回复发回原 IM 会话。

启动时还会做 recovery scan，补发上次运行中断时未通知的 job。

### 9. PM 主动跟进层

`clawwork/pm_scheduler.py` 定期扫描 OpenClaw PM 实例中的 `task_graph.json`：

- 找出超时、待确认、阻塞、未分配、无截止日期等任务。
- 生成主动追问或日报。
- 通过企业微信自建应用私聊负责人或群发提醒。

## 典型数据流

### 普通 IM 对话

1. 用户在飞书、企业微信或钉钉发消息。
2. 对应 channel 解析消息、识别用户、下载附件、判断权限。
3. 创建或更新任务记录。
4. 调用 OpenClaw 或 Hermes Agent。
5. Agent 返回文本、工具调用结果或生成文件。
6. ClawWork 把结果发回原 IM 会话，并更新任务状态。
7. 用户可在 `/taskboard` 查看任务进度和结果。

### 财报图片处理

1. 对接人发送财报图片。
2. ClawWork 缓存图片路径。
3. workflow dispatcher 把非管理员图片消息路由到 `s2_receive_report`。
4. 执行 OCR，判断资产负债表、利润表、现金流量表是否齐全。
5. 齐全则导入数据库并通知管理员；不齐全则生成补件话术并回复对接人。

### 异步后台任务

1. Agent 提交长耗时任务给 worker。
2. Worker 完成后 POST `/internal/job-done`。
3. ClawWork 根据 job 上下文唤醒 Hermes。
4. Hermes 整理结果。
5. ClawWork 把最终结果发回用户。

## 运行方式

### 本地运行

安装依赖：

```bash
pip install -r requirements.txt
```

初始化数据库：

```bash
python -c "from clawwork.database import init_db; init_db()"
```

启动服务：

```bash
python -m clawwork.main
```

默认监听：

```text
127.0.0.1:5003
```

也可以通过环境变量修改：

```bash
API_HOST=0.0.0.0 API_PORT=5003 python -m clawwork.main
```

### 构建任务看板

```bash
cd taskboard
npm install
npm run build
```

构建产物在 `taskboard/dist/`，FastAPI 启动时如果发现该目录，会自动挂载到 `/taskboard`。

### Docker 运行

```bash
docker compose --env-file .env -p clawwork up -d
```

`docker-compose.yml` 会挂载数据、上传和输出目录，并把服务暴露到 `${API_PORT:-5003}`。

## 关键配置项

常用环境变量：

- `API_HOST`、`API_PORT`：FastAPI 监听地址和端口。
- `DATABASE_URL`：数据库连接，默认 `sqlite:///./clawwork.db`。
- `REDIS_URL`：Redis 地址。
- `CHANNELS_ENABLED`：启用的渠道，例如 `feishu,wecom_app,dingtalk`。
- `AGENT_BACKEND`：`openclaw` 或 `hermes`。
- `OPENCLAW_HOST_SERVICE_URL`：OpenClaw Host Service 地址。
- `HERMES_GATEWAY_URL`：管理员 Hermes Gateway。
- `HERMES_CONTACT_GATEWAY_URL`：普通联系人 Hermes Gateway。
- `JWT_SECRET_KEY`：任务看板 token 签名密钥。
- `CLAWWORK_INTERNAL_API_TOKEN`：内部 API Bearer token。
- `IMAGE_UPLOAD_DIR`：图片和上传文件目录。
- `FILE_OUTPUTS_DIR`：输出文件目录。
- `USE_MANAGED_HISTORY`：是否启用 ClawWork 自管会话历史。
- `SUMMARY_LLM_*`：历史摘要模型配置。

渠道相关配置在 `clawwork/config.py` 中集中定义，包括飞书、企业微信、钉钉的 app id、secret、token、AES key、agent id 等。

## 目录结构

```text
clawwork/
  main.py                 FastAPI 入口
  config.py               环境变量配置
  database.py             数据库连接和建表
  models.py               SQLAlchemy 模型
  auth.py                 JWT 和系统管理员判断
  instance_manager.py     OpenClaw 用户实例管理
  jobs.py                 异步 job 完成回调和 Agent 唤醒
  pm_scheduler.py         PM 主动跟进定时器
  channels/               飞书、企业微信、钉钉等渠道
  agent/                  OpenClaw/Hermes 后端抽象与实现
  workflows/              业务工作流和步骤
  tasks/                  任务 CRUD 和任务 API
  host_service/           OpenClaw host service 相关代码
  openclaw/               OpenClaw 客户端和渠道辅助
taskboard/                React 任务看板
hermes-patches/           Hermes 相关补丁
docs/                     项目补充文档
Dockerfile                容器镜像
docker-compose.yml        多项目部署模板
requirements.txt          Python 依赖
install.sh                简易安装脚本
```

## 当前能力总结

ClawWork 当前主要功能是：

- 接入飞书、企业微信、钉钉消息。
- 把 IM 消息转成 Agent 请求。
- 支持 OpenClaw per-user 实例管理。
- 支持 Hermes Gateway 流式调用、多轮历史、摘要和图片输入。
- 管理任务状态并提供任务看板。
- 处理财报催收、财报图片 OCR、补件提醒等业务 workflow。
- 支持后台异步任务完成后的 Agent 唤醒和结果通知。
- 支持企业微信文件上传、卡片消息、PM 主动追进度。
- 提供内部 API 让外部系统同步会话历史、登记业务消息映射和代发消息。
