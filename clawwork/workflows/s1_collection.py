"""
S1 主动催收 Flow

管理员触发后：
1. 计算当前季度
2. 获取待催收企业列表
3. 对每家企业：生成话术（Hermes）→ 发飞书消息 → 标记已催收
4. 汇报管理员
"""
import logging

from clawwork.workflows.context import WorkflowContext
from clawwork.workflows.steps.feishu_steps import notify_admin, ack_contact
from clawwork.workflows.steps.script_steps import get_pending_companies, mark_contacted, get_current_quarter

logger = logging.getLogger(__name__)


async def s1_collection(ctx: WorkflowContext):
    """S1 主动催收完整 flow"""
    from clawwork.channels.feishu import send_text_message
    from clawwork.workflows.steps.hermes_steps import hermes_step

    # Step 1: 确定季度
    quarter = ctx.quarter or get_current_quarter()
    logger.info(f"[S1] Starting collection for quarter={quarter}, triggered by {ctx.open_id}")

    # 先告知管理员已开始
    await ack_contact(ctx.open_id, ctx.chat_id, ctx.chat_type, f"好的，开始 {quarter} 催收，稍等～")

    try:
        # Step 2: 获取待催收企业
        pending = await get_pending_companies(quarter)
        first_contact = pending.get("should_first_contact", [])
        remind = pending.get("should_remind", [])
        all_pending = first_contact + remind

        if not all_pending:
            await ack_contact(
                ctx.open_id, ctx.chat_id, ctx.chat_type,
                f"{quarter} 没有待催收企业，大家都已提交财报 ✅"
            )
            return

        # Step 3: 对每家企业发催收消息
        sent = []
        failed = []
        for company in all_pending:
            company_name = company.get("company_name", "")
            contact_id = company.get("contact_feishu_id", "")
            company_id = company.get("company_id")
            is_first = company in first_contact

            if not contact_id:
                logger.warning(f"[S1] No feishu contact for {company_name}, skipping")
                continue

            try:
                # 生成催收话术（Hermes）
                round_str = "首次" if is_first else "二次"
                prompt = (
                    f"请为「{company_name}」生成一条{round_str}财报催收消息。"
                    f"催收季度：{quarter}。语气礼貌友好，不超过100字，用中文。"
                )
                message = await hermes_step(ctx, prompt)
                if not message:
                    message = f"您好，{quarter} 财报还未收到，麻烦尽快提交，谢谢！"

                # 发飞书消息给对接人
                await send_text_message(contact_id, message)
                logger.info(f"[S1] Sent {round_str} collection to {company_name} ({contact_id})")

                # 标记已催收
                if company_id:
                    await mark_contacted(company_id, quarter)

                sent.append(company_name)

            except Exception as e:
                logger.error(f"[S1] Failed to contact {company_name}: {e}")
                failed.append(company_name)

        # Step 4: 汇报管理员
        summary_lines = [f"📋 {quarter} 催收完成"]
        if sent:
            summary_lines.append(f"✅ 已发送（{len(sent)} 家）：{', '.join(sent)}")
        if failed:
            summary_lines.append(f"❌ 发送失败（{len(failed)} 家）：{', '.join(failed)}")

        await notify_admin("\n".join(summary_lines))

    except Exception as e:
        logger.error(f"[S1] Flow failed: {e}", exc_info=True)
        await ack_contact(
            ctx.open_id, ctx.chat_id, ctx.chat_type,
            f"催收流程遇到问题：{e}"
        )
        await notify_admin(f"⛔ S1 催收流程失败：{e}")
