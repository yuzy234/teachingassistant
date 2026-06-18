#!/usr/bin/env bash
# 幂等地给 Hermes 的 api_server.py 打上 accept-rich-history patch。
#
# 用法：
#   bash hermes-patches/apply.sh [HERMES_DIR]
#
# HERMES_DIR 默认读 $HERMES_INSTALL_DIR，否则 $HOME/hermes-agent。
# 打过了就跳过；没打过就打并保留 .bak.<timestamp>。
#
# 为什么这个 patch 必要：Hermes /v1/responses 的 conversation_history 默认
# 只收 {role, content} 字符串，会丢掉 tool_calls/tool_call_id/name 字段。
# ClawWork B v2 自管 history 靠这些字段保 tool_call/result 原生配对；
# 没打 patch 要扁平化成 [调用工具 X] 文本，模型会模仿语法不调工具（#6972）。

set -euo pipefail

HERMES_DIR="${1:-${HERMES_INSTALL_DIR:-$HOME/hermes-agent}}"
TARGET="$HERMES_DIR/gateway/platforms/api_server.py"
MARKER="# Haitang patch: preserve tool_calls"

if [ ! -f "$TARGET" ]; then
  echo "ERROR: 找不到 $TARGET" >&2
  echo "       请确认 HERMES_DIR 指到 hermes-agent 源码根目录" >&2
  exit 1
fi

if grep -qF "$MARKER" "$TARGET"; then
  echo "✓ $TARGET 已打过 patch（发现 marker '$MARKER'），跳过"
  exit 0
fi

BAK="${TARGET}.bak.$(date +%Y%m%d_%H%M%S)"
cp "$TARGET" "$BAK"
echo "→ 备份到 $BAK"

python3 - "$TARGET" <<'PY'
import sys
path = sys.argv[1]
with open(path) as f:
    src = f.read()

# 适配 Hermes v0.9.x（旧版）—— content 直接 str()
OLD_V09 = '''            for i, entry in enumerate(raw_history):
                if not isinstance(entry, dict) or "role" not in entry or "content" not in entry:
                    return web.json_response(
                        _openai_error(f"conversation_history[{i}] must have 'role' and 'content' fields"),
                        status=400,
                    )
                conversation_history.append({"role": str(entry["role"]), "content": str(entry["content"])})'''

NEW_V09 = '''            for i, entry in enumerate(raw_history):
                if not isinstance(entry, dict) or "role" not in entry:
                    return web.json_response(
                        _openai_error(f"conversation_history[{i}] must have 'role' field"),
                        status=400,
                    )
                # Haitang patch: preserve tool_calls/tool_call_id/name so clients
                # can supply structured OpenAI-Chat history (assistant.tool_calls,
                # role=tool with tool_call_id). Content may be missing/empty
                # for assistants that only emit tool_calls.
                _content = entry.get("content")
                if _content is None:
                    _content = ""
                elif not isinstance(_content, (str, list)):
                    _content = str(_content)
                _hist_msg = {"role": str(entry["role"]), "content": _content}
                for _k in ("tool_calls", "tool_call_id", "name"):
                    if entry.get(_k) is not None:
                        _hist_msg[_k] = entry[_k]
                conversation_history.append(_hist_msg)'''

# 适配 Hermes v0.10+ —— content 走 _normalize_multimodal_content
OLD_V10 = '''            for i, entry in enumerate(raw_history):
                if not isinstance(entry, dict) or "role" not in entry or "content" not in entry:
                    return web.json_response(
                        _openai_error(f"conversation_history[{i}] must have 'role' and 'content' fields"),
                        status=400,
                    )
                try:
                    entry_content = _normalize_multimodal_content(entry["content"])
                except ValueError as exc:
                    return _multimodal_validation_error(exc, param=f"conversation_history[{i}].content")
                conversation_history.append({"role": str(entry["role"]), "content": entry_content})'''

NEW_V10 = '''            for i, entry in enumerate(raw_history):
                if not isinstance(entry, dict) or "role" not in entry:
                    return web.json_response(
                        _openai_error(f"conversation_history[{i}] must have 'role' field"),
                        status=400,
                    )
                # Haitang patch: preserve tool_calls/tool_call_id/name so clients
                # can supply structured OpenAI-Chat history (assistant.tool_calls,
                # role=tool with tool_call_id). Content may be missing/empty
                # for assistants that only emit tool_calls.
                _raw_content = entry.get("content")
                if _raw_content is None:
                    entry_content = ""
                else:
                    try:
                        entry_content = _normalize_multimodal_content(_raw_content)
                    except ValueError as exc:
                        return _multimodal_validation_error(exc, param=f"conversation_history[{i}].content")
                _hist_msg = {"role": str(entry["role"]), "content": entry_content}
                for _k in ("tool_calls", "tool_call_id", "name"):
                    if entry.get(_k) is not None:
                        _hist_msg[_k] = entry[_k]
                conversation_history.append(_hist_msg)'''

total = 0
for OLD, NEW, label in ((OLD_V09, NEW_V09, "v0.9-style"), (OLD_V10, NEW_V10, "v0.10-style")):
    cnt = src.count(OLD)
    if cnt:
        src = src.replace(OLD, NEW)
        total += cnt
        print(f"✓ 替换了 {cnt} 处 {label}")

if total == 0:
    sys.stderr.write(
        "ERROR: 没找到任何待替换的代码块（v0.9 / v0.10 两套都不匹配）。\n"
        "       可能 Hermes 版本变了或上游已合等价改动。\n"
    )
    sys.exit(2)

with open(path, "w") as f:
    f.write(src)
print(f"✓ 共替换 {total} 处")
PY

# 语法 check（用 Hermes 自带的 venv）
if [ -x "$HERMES_DIR/venv/bin/python" ]; then
  "$HERMES_DIR/venv/bin/python" -m py_compile "$TARGET" && echo "✓ 语法检查通过"
else
  python3 -m py_compile "$TARGET" && echo "✓ 语法检查通过（系统 python）"
fi

echo ""
echo "✓ patch 已应用到 $TARGET"

# ── Patch #2：context_compressor.py（deepseek thinking-disabled + 摘要预算放宽）─
PATCH2="$(cd "$(dirname "$0")" && pwd)/context-compressor-deepseek.patch"
TARGET2="$HERMES_DIR/agent/context_compressor.py"
MARKER2='thinking.*disabled'

if [ ! -f "$PATCH2" ]; then
  echo "  (跳过 patch #2：未找到 $PATCH2)"
elif [ ! -f "$TARGET2" ]; then
  echo "  (跳过 patch #2：找不到 $TARGET2)"
elif grep -qE "$MARKER2" "$TARGET2"; then
  echo "✓ $TARGET2 已打过 patch #2，跳过"
else
  BAK2="${TARGET2}.bak.$(date +%Y%m%d_%H%M%S)"
  cp "$TARGET2" "$BAK2"
  echo "→ 备份到 $BAK2"
  if patch -p3 --forward --quiet "$TARGET2" < "$PATCH2"; then
    echo "✓ patch #2 应用成功（context_compressor）"
    if [ -x "$HERMES_DIR/venv/bin/python" ]; then
      "$HERMES_DIR/venv/bin/python" -m py_compile "$TARGET2" && echo "✓ 语法检查通过"
    else
      python3 -m py_compile "$TARGET2" && echo "✓ 语法检查通过（系统 python）"
    fi
  else
    echo "  ⚠ patch #2 应用失败（可能 Hermes 版本与生成 diff 时不一致），已回滚"
    cp "$BAK2" "$TARGET2"
  fi
fi

echo ""
echo "  下一步：重启 Hermes gateway 让新代码生效"
