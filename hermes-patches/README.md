# Hermes 本地 Patch

服务器侧给 Hermes 上游代码打的两个 patch，由 `apply.sh` 一键幂等应用。

## Patch #1：accept-rich-history（`gateway/platforms/api_server.py`）

ClawWork B v2 自管 history 依赖 Hermes 接受结构化 `conversation_history`。
Hermes 上游默认只收 `{role, content}` 字符串，会丢掉 `tool_calls` /
`tool_call_id` / `name` 字段，导致 tool_call/result 配对失效。

文件：`accept-rich-history.patch`（apply.sh 内联式 Python 替换）

## Patch #2：context-compressor-deepseek（`agent/context_compressor.py`）

把 Hermes 内置压缩器适配 deepseek-v4-flash 之类的 reasoning 模型 + 放宽摘要预算：

- `_SUMMARY_TOKENS_CEILING` 12K → 32K：保留更多关键细节（文件路径/命令输出/错误等）
- `max_summary_tokens` 公式 `* 0.05 → * 0.125`：256K context 能用满 32K 摘要
- `call_kwargs["extra_body"] = {"thinking": {"type": "disabled"}}`（仅在 model 含
  `deepseek` / `reasoner` 时）：关掉 reasoning 阶段，避免 reasoning 抢光
  max_tokens 导致 `content` 为空（摘要失败）

文件：`context-compressor-deepseek.patch`（标准 unified diff）

## 打 patch

```bash
# 默认从 $HERMES_INSTALL_DIR 或 ~/hermes-agent 找
bash hermes-patches/apply.sh

# 或显式指定
bash hermes-patches/apply.sh /home/invest/hermes-agent
```

幂等：已打过会检测 marker 并跳过；没打过会先备份 `.bak.<时间>` 再改。

## 撤销 patch

```bash
HERMES=/home/invest/hermes-agent
ls -t $HERMES/gateway/platforms/api_server.py.bak.* | head -1 \
  | xargs -I {} cp {} $HERMES/gateway/platforms/api_server.py
```

## 兼容版本

`apply.sh` 内置两套替换模板自动匹配:
- **v0.9.x**：原始的 `str(entry["content"])` 风格
- **v0.10+**：经过 `_normalize_multimodal_content` 包装的风格

两套都跑一遍替换，加起来打到所有 raw_history 校验循环。

## 升级 Hermes 后

1. 如果 Hermes 上游合了等价改动（关注 Hermes issue #6972 及同主题 PR），
   `apply.sh` 会报 "没找到待替换的代码块"，意味着可以丢弃这个 patch。
2. 如果代码块改了但还没合等价改动，`apply.sh` 同样会报错 → 需要人工
   更新 `apply.sh` 里的 `OLD` / `NEW` 字符串，对齐新版本。

## patch 内容

修改 `gateway/platforms/api_server.py` 两处 `conversation_history` 校验循环：
放松 "必须有 content" 的约束（assistant 只带 tool_calls 时 content 为空），
并保留 `tool_calls` / `tool_call_id` / `name` 字段透传给下游 agent。
