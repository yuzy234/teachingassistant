"""
S2 收到财报 Flow

对接人发来财报图片后：
1. 立即确认
2. OCR 识别
3a. 识别完整 → 入库 → 更新催收状态 → 通知管理员 → 回复对接人
3b. 识别不完整 → Hermes 生成补件话术 → 发给对接人 → 通知管理员
"""
import logging

from clawwork.workflows.context import WorkflowContext
from clawwork.workflows.steps.feishu_steps import ack_contact, notify_admin
from clawwork.workflows.steps.script_steps import run_ocr, import_to_db, update_collection_status

logger = logging.getLogger(__name__)

REQUIRED_STATEMENTS = {"balance_sheet", "income", "cash_flow"}


async def s2_receive_report(ctx: WorkflowContext):
    """S2 收到财报完整 flow"""
    from clawwork.workflows.steps.hermes_steps import hermes_step

    # Step 1: 立即确认
    await ack_contact(ctx.open_id, ctx.chat_id, ctx.chat_type, "收到了，正在处理～")

    try:
        # Step 2: OCR 识别
        logger.info(f"[S2] Starting OCR for {len(ctx.image_paths)} images from {ctx.open_id}")
        ocr_result = await run_ocr(ctx.image_paths, user_message=ctx.text)
        statements = set(ocr_result.get("statements", []))
        missing = REQUIRED_STATEMENTS - statements

        if not missing:
            # Step 3a: 三张表都齐 → 入库
            output_path = ocr_result.get("output_path", "")
            db_result = await import_to_db(output_path)

            company_name = db_result.get("company_name", "（未知企业）")
            period = db_result.get("period", "")
            total_items = db_result.get("total_items", 0)
            company_id = db_result.get("company_id")

            # Step 4a: 更新催收状态
            if company_id and ctx.quarter:
                await update_collection_status(company_id, ctx.quarter, "stored")

            # Step 5a: 通知管理员
            summary = f"✅ {company_name} {period} 财报已入库，共 {total_items} 条数据"
            await notify_admin(summary)

            # Step 6a: 回复对接人
            await ack_contact(ctx.open_id, ctx.chat_id, ctx.chat_type, "已收到，感谢～")

        else:
            # Step 3b: 有缺失 → Hermes 生成补件请求
            missing_names = {
                "balance_sheet": "资产负债表",
                "income": "利润表",
                "cash_flow": "现金流量表",
            }
            missing_display = "、".join(missing_names.get(s, s) for s in missing)
            prompt = (
                f"请生成一条温和、礼貌的补件请求消息，说明我们收到了财报但缺少以下内容：{missing_display}。"
                f"请用中文，语气亲切，不超过100字。"
            )
            resubmit_msg = await hermes_step(ctx, prompt)
            if not resubmit_msg:
                resubmit_msg = f"您好，收到财报了，但缺少 {missing_display}，麻烦补充发送，谢谢～"

            # Step 4b: 发给对接人
            await ack_contact(ctx.open_id, ctx.chat_id, ctx.chat_type, resubmit_msg)

            # Step 5b: 更新状态 + 通知管理员
            if ctx.company_id and ctx.quarter:
                await update_collection_status(ctx.company_id, ctx.quarter, "need_revision")
            await notify_admin(f"⚠️ 收到财报但不完整（缺少 {missing_display}），已请对接人补件")

    except Exception as e:
        logger.error(f"[S2] Flow failed for {ctx.open_id}: {e}", exc_info=True)
        await ack_contact(
            ctx.open_id, ctx.chat_id, ctx.chat_type,
            "处理财报时遇到问题，已通知管理员，请稍候。"
        )
        await notify_admin(f"⛔ S2 财报处理失败（{ctx.open_id}）：{e}")
