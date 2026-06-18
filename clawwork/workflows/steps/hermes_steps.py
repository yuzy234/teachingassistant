"""
Hermes 作为 workflow 节点 — 需要 LLM 推理的步骤
"""
import logging
from typing import Optional

from clawwork.workflows.context import WorkflowContext

logger = logging.getLogger(__name__)


async def hermes_step(ctx: WorkflowContext, prompt: str,
                      skill: Optional[str] = None) -> str:
    """
    调 Hermes API，返回文本结果。

    用于 workflow 中需要 LLM 推理的步骤（生成催收话术、补件请求等）。
    使用当前用户的 conversation session（有状态）。
    """
    from clawwork.agent import get_agent_backend

    backend = get_agent_backend()
    try:
        reply, _ = await backend.call(
            ctx.user_id, prompt,
            channel="feishu",
            open_id=ctx.open_id,
            chat_id=ctx.chat_id,
            chat_type=ctx.chat_type,
            is_admin=ctx.is_admin,
        )
        return reply or ""
    except Exception as e:
        logger.error(f"hermes_step failed: {e}")
        raise


async def hermes_classify_intent(text: str, user_id: str, available_workflows: list[str]) -> dict:
    """
    调 Hermes /v1/responses 做意图分类，独立 session，返回 JSON。

    不传 conversation，每次独立判断，快速轻量。
    """
    import json
    import httpx
    from clawwork.config import settings

    prompt = (
        f"根据用户消息，判断是否需要触发以下工作流之一：{available_workflows}\n"
        f"如果需要，返回 {{\"workflow_id\": \"<id>\"}}；否则返回 {{\"workflow_id\": null}}。\n"
        f"只返回 JSON，不要其他内容。\n"
        f"用户消息：{text}"
    )

    payload = {
        "model": "default",
        "input": prompt,
        "stream": False,
        # 不传 conversation → 独立 session，轻量快速
    }

    headers = {
        "Authorization": f"Bearer {settings.hermes_gateway_token}",
        "Content-Type": "application/json",
    }

    url = f"{settings.hermes_gateway_url.rstrip('/')}/v1/responses"

    try:
        async with httpx.AsyncClient(timeout=30) as client:
            resp = await client.post(url, json=payload, headers=headers)
            resp.raise_for_status()
            data = resp.json()

        # 提取文本回复
        output = data.get("output", [])
        reply_text = ""
        if isinstance(output, list):
            for item in output:
                if item.get("type") == "message":
                    for c in item.get("content", []):
                        if c.get("type") == "output_text":
                            reply_text += c.get("text", "")
        elif isinstance(output, str):
            reply_text = output

        # 解析 JSON
        reply_text = reply_text.strip()
        # 去掉 markdown 代码块
        if reply_text.startswith("```"):
            lines = reply_text.splitlines()
            reply_text = "\n".join(lines[1:-1] if lines[-1] == "```" else lines[1:])

        return json.loads(reply_text)

    except Exception as e:
        logger.warning(f"hermes_classify_intent failed: {e}, defaulting to no workflow")
        return {"workflow_id": None}
