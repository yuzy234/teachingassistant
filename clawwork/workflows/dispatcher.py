"""
WorkflowDispatcher — 意图识别 + workflow 路由

匹配规则优先级：
1. 非管理员 + 有图片 → s2_receive_report（代码路径，不走 LLM）
2. 其他 → Hermes 轻量意图分类（独立 session，不带历史）
3. 无匹配 → None（走 Hermes 自由对话）
"""
import logging
from typing import Optional

from clawwork.workflows.context import WorkflowContext

logger = logging.getLogger(__name__)

# workflow 注册表（lazy import 避免循环依赖）
def _get_workflow_registry() -> dict:
    from clawwork.workflows.s2_receive_report import s2_receive_report
    from clawwork.workflows.s1_collection import s1_collection
    return {
        "s2_receive_report": s2_receive_report,
        "s1_collection": s1_collection,
    }


async def detect_workflow_id(ctx: WorkflowContext) -> Optional[str]:
    """
    检测消息对应的 workflow_id。

    Returns None 表示走 Hermes 自由对话。
    """
    # 特例：非管理员 + 有图片 → 直接判定 S2，无需 LLM
    if not ctx.is_admin and ctx.image_paths:
        logger.info(f"Auto-dispatch to s2_receive_report: non-admin {ctx.open_id} with {len(ctx.image_paths)} images")
        return "s2_receive_report"

    # 管理员 + 有图片：也可能是收到财报，让 LLM 判断
    # （管理员更多情况是操作指令，所以让 LLM 判断）

    # 其他情况：Hermes 轻量意图分类
    registry = _get_workflow_registry()
    available = list(registry.keys())

    from clawwork.workflows.steps.hermes_steps import hermes_classify_intent
    result = await hermes_classify_intent(ctx.text, ctx.user_id, available)
    workflow_id = result.get("workflow_id")

    if workflow_id and workflow_id in registry:
        logger.info(f"Hermes classified intent: {workflow_id} for user {ctx.open_id}")
        return workflow_id

    return None


async def run_workflow(workflow_id: str, ctx: WorkflowContext):
    """执行指定 workflow"""
    registry = _get_workflow_registry()
    flow_fn = registry.get(workflow_id)
    if not flow_fn:
        logger.error(f"Unknown workflow_id: {workflow_id}")
        return
    logger.info(f"Running workflow: {workflow_id} for {ctx.open_id}")
    await flow_fn(ctx)
