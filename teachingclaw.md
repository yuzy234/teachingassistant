# TeachingClaw 当前 Pipeline

本文记录当前这套 TeachingClaw 服务的实际链路、输入输出、关键组件和已知行为。

## 一句话概括

当前 TeachingClaw 是一套“飞书机器人 + 本地 ClawWork 中间层 + 远程 Hermes Agent”的服务。

用户在飞书里和机器人对话，ClawWork 负责接收飞书消息、下载图片和文件、管理会话历史、调用远程 Hermes，然后把 Hermes 的回答发回飞书。

当前主链路是：

```text
飞书 App / 机器人
-> 本地 ClawWork
-> 本地 SSH 隧道 127.0.0.1:18642
-> 远程 hermes-clawwork-http.service
-> 远程 Hermes CLI / skills
-> ClawWork
-> 飞书回复
```

## 当前接入的飞书 App

当前 ClawWork 连接的是这个飞书 App：

```text
FEISHU_APP_ID=cli_aab881d9a7639cca
FEISHU_BOT_OPEN_ID=ou_d009d021eca0c81b747d137f81cc28f7
```

当前飞书连接方式是 WebSocket 长连接：

```text
FEISHU_CONNECTION_MODE=websocket
CHANNELS_ENABLED=feishu
```

也就是说，飞书消息不是通过公网 HTTP 回调进来的，而是 ClawWork 主动连到飞书长连接服务，飞书再把消息事件推给这个连接。

## 本地 ClawWork

本地 ClawWork 位于：

```text
/home/yzy/part1/agent/clawwork-master
```

当前监听：

```text
127.0.0.1:5003
```

健康检查：

```text
http://127.0.0.1:5003/health
```

当前本地关键配置：

```text
DATABASE_URL=sqlite:////home/yzy/part1/agent/clawwork-master/data/clawwork.db
HERMES_GATEWAY_URL=http://127.0.0.1:18642
IMAGE_UPLOAD_DIR=/home/yzy/part1/agent/clawwork-master/uploads
USE_MANAGED_HISTORY=true
```

ClawWork 的作用不是直接回答问题，而是做中间层：

- 接收飞书私聊和群聊消息。
- 判断私聊 / 群聊。
- 群聊里处理 `@机器人` 的文字消息。
- 下载飞书图片、文件。
- 把图片转换成 Hermes 能接收的输入。
- 维护每个用户、每个群里的会话历史。
- 调用 Hermes。
- 把 Hermes 回复发回飞书。

## 远程 Hermes 侧

远程服务器上保留了旧 Hermes 服务，同时新加了一套给 ClawWork 用的 wrapper。

远程当前相关服务可以理解为：

```text
hermes-gateway.service
旧服务，原来已有的 Hermes 网关，保持运行，不属于当前 ClawWork 新链路。

hermes-clawwork-http.service
新服务，给 ClawWork 使用的 HTTP wrapper，监听远程 127.0.0.1:18642。
```

本地不能直接访问远程 `127.0.0.1:18642`，所以本机起了 SSH 隧道：

```text
本地 127.0.0.1:18642
-> 远程 127.0.0.1:18642
```

ClawWork 实际请求的是：

```text
http://127.0.0.1:18642/v1/responses
```

这个请求通过 SSH 隧道转到远程 `hermes-clawwork-http.service`。

## Wrapper 是什么

这里的 wrapper 是一个 HTTP 适配层。

Hermes 本身更接近本地命令行 Agent，不一定天然就是 ClawWork 能直接调用的 HTTP 服务。所以远程有一个 wrapper：

```text
ClawWork HTTP 请求
-> wrapper 接收
-> wrapper 整理 prompt、图片、上下文
-> 调用 Hermes CLI
-> wrapper 把结果包装成 HTTP 响应
-> ClawWork 收到结果
```

图片输入时，wrapper 还会做一件关键事：

```text
ClawWork 把图片作为 data URL 传给 wrapper
-> wrapper 解码图片
-> 保存到远程 /root/.hermes-clawwork/incoming_images/
-> 把远程图片路径交给 Hermes
```

## 私聊消息流程

私聊纯文字：

```text
用户私聊机器人发文字
-> 飞书 WebSocket 事件
-> clawwork/channels/feishu_ws.py
-> _handle_text()
-> HermesBackend.call()
-> SSH 隧道
-> 远程 wrapper
-> Hermes
-> ClawWork 回复飞书私聊
-> 写入 managed_conversation_history
```

私聊纯图片：

```text
用户私聊发图片
-> ClawWork 收到 image 事件
-> 用飞书 API 下载图片
-> 保存到本地 uploads/
-> 放入该用户的图片 buffer
-> 回复“收到第 N 张图片，发完后告诉我一声”
```

用户随后发文字，比如：

```text
发完了，解释一下
```

ClawWork 会：

```text
取出图片 buffer
-> 把图片路径注入本轮消息
-> 同时把图片文件作为 image_paths 传给 Hermes
-> Hermes 读图并回答
```

私聊“文字 + 图片同一条发送”：

飞书客户端会把这类消息发成 `post` 富文本，而不是普通 `text` 或 `image`。

当前 ClawWork 已支持：

```text
post 富文本
-> 提取文字
-> 提取图片 image_key
-> 下载图片
-> 同一轮把文字和图片一起传给 Hermes
```

## 群聊消息流程

群聊纯文字：

```text
群里 @机器人 发文字
-> ClawWork 处理
-> Hermes
-> 回复到群
```

群聊文字必须 `@机器人` 才会处理。没有 @ 的群聊纯文字会被忽略，避免机器人监听群里所有聊天。

群聊纯图片：

当前逻辑允许群聊图片不 @ 机器人也被接收，因为飞书群图片事件通常没有 mention 字段。

流程：

```text
群里发图片
-> ClawWork 下载图片
-> 保存到 uploads/
-> 放入 群 ID + 发送人 的图片 buffer
-> 回复“收到第 N 张图片，发完后告诉我一声”
```

随后用户在群里：

```text
@teachingclaw 解析一下刚才的图片
```

ClawWork 会用这个群和这个发送人的 buffer，把图片带给 Hermes。

群聊“文字 + 图片同一条发送”：

飞书也会发成 `post` 富文本。

当前已支持：

```text
群里 post 富文本
-> 提取文字
-> 提取图片
-> 下载图片
-> 同一轮传给 Hermes
-> 回复到群
```

## 图片保存位置

图片本体不存数据库。

本地图片保存到：

```text
/home/yzy/part1/agent/clawwork-master/uploads/
```

远程 wrapper 收到图片后，会另存一份到：

```text
/root/.hermes-clawwork/incoming_images/
```

数据库里只记录对话文本和图片路径，不记录图片二进制内容。

## 数据库记录

当前 SQLite 数据库：

```text
/home/yzy/part1/agent/clawwork-master/data/clawwork.db
```

当前主要会用到这些表：

```text
user_bindings
managed_conversation_history
conversation_summary
work_tasks
```

当前飞书对话主要写入：

```text
managed_conversation_history
```

这里保存每一轮用户消息和 assistant 回复。会话 key 大致是：

```text
私聊：
feishu:dm:<open_id>

群聊里某个用户：
feishu:group:<chat_id>:<open_id>
```

所以不同用户、不同群聊里的上下文是分开的。

当前普通飞书对话不会每条都写 `work_tasks`。`work_tasks` 更多是任务看板和异步任务场景使用。

## 会话历史和图片的关系

需要注意：图片本体和会话历史是分离的。

第一次发图时：

```text
图片文件会随本轮请求传给 Hermes
Hermes 能读图
```

第二次只发文字追问时：

```text
ClawWork 默认只带文字历史
历史里可能有图片路径
但不会自动重新把图片文件传给 Hermes
```

因此第二次追问时，Hermes 可能会说：

```text
图片路径在本机不可访问
```

这不是图片立即丢失，而是因为历史里的路径是 ClawWork 本地路径，远程 Hermes 当前轮没有重新收到图片文件本体。

当前设计更像：

```text
图片只在发送图片那一轮作为可读输入
后续追问主要依赖上一轮识别出的文字内容和对话历史
```

如果将来要让后续追问也能重新看图，需要改成“最近图片自动重传”或“第一次解析时生成更完整的结构化摘要”。

## Skill 在哪里

当前真正执行 skill 的地方在远程 Hermes 环境，不在本地 ClawWork。

远程 skill 目录大致是：

```text
/root/.hermes-clawwork/skills/
```

ClawWork 不直接决定使用哪个 skill。它把用户消息、图片和上下文传给 Hermes，由 Hermes 根据自身 skill 描述和任务内容选择怎么处理。

当前链路里 ClawWork 的职责是：

```text
接飞书
管上下文
传图片和文件
调用 Hermes
回发飞书
```

Hermes 的职责是：

```text
理解任务
使用 skill / MCP / 工具
生成最终答案
```

## 当前支持的输入类型

当前已经支持：

```text
私聊纯文字
私聊纯图片
私聊文字 + 图片同条富文本
群聊 @机器人 纯文字
群聊纯图片缓存
群聊 @机器人 后处理已缓存图片
群聊文字 + 图片同条富文本
文件消息基础缓存 / 透传
```

当前不建议依赖：

```text
不 @ 机器人的群聊纯文字
第二轮追问时自动重新读上一轮图片
把图片二进制存数据库
```

## 当前运行状态检查

本地 ClawWork：

```bash
python - <<'PY'
import urllib.request
print(urllib.request.urlopen('http://127.0.0.1:5003/health').read().decode())
PY
```

远程 wrapper 隧道：

```bash
python - <<'PY'
import urllib.request
print(urllib.request.urlopen('http://127.0.0.1:18642/health').read().decode())
PY
```

查看本地进程：

```bash
ps -ef | rg 'clawwork.main|start_ssh_tunnel|ssh -o ServerAlive'
```

查看日志：

```bash
tail -n 100 logs/clawwork.log
```

典型正常日志包括：

```text
Connecting to Feishu WebSocket (app_id=...)
connected to wss://msg-frontier.feishu.cn/ws/v2
Feishu text [p2p]
Feishu text [group]
Feishu image [p2p/contact]
Feishu post [group] ... images=1
Hermes SSE call ... images=1
HTTP Request: POST http://127.0.0.1:18642/v1/responses "HTTP/1.1 200 OK"
```

## 和旧 Hermes 服务的关系

远程旧服务：

```text
hermes-gateway.service
```

仍然保留，不属于当前 TeachingClaw 新链路。

当前新链路使用：

```text
hermes-clawwork-http.service
```

所以当前方案没有替换旧 Hermes 服务，只是新增了一套 ClawWork 专用的 HTTP wrapper。

