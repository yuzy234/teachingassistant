"""通用异步 job 完成回调 → 唤醒 Hermes Agent

Worker 完成任务后 POST 到 /internal/job-done {"job_id": "..."}。
我们：
  1. 查 async_jobs 拿调用方上下文（caller_open_id, conversation, original_text, ...）
  2. 拼一段 [系统] 提示注入对应 Hermes 实例（admin → 8642，contact → 8644）
  3. 把 Hermes 回复（如果有）通过 reply_text 发给用户

Hermes 这次响应是新一轮 turn，之前 job_submit 时已经记账好了所有上下文。
"""
from __future__ import annotations

import json
import logging
import os
from typing import Any

import httpx
import pymysql
import pymysql.cursors

from clawwork.config import settings
from clawwork.auth import is_system_admin

logger = logging.getLogger(__name__)


def _db():
    return pymysql.connect(
        host=os.environ.get("MYSQL_HOST", "127.0.0.1"),
        port=int(os.environ.get("MYSQL_PORT", "3306")),
        user=os.environ.get("MYSQL_USER", "root"),
        password=os.environ.get("MYSQL_PASSWORD", ""),
        database=os.environ.get("MYSQL_DB", "haitang"),
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
        connect_timeout=10,
        autocommit=False,
    )


def _fetch_job(job_id: str) -> dict | None:
    with _db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT job_id, job_type, worker, status, params, result, error,
                       caller_open_id, caller_user_id, chat_id, chat_type,
                       conversation, original_text,
                       submitted_at, started_at, completed_at
                FROM async_jobs WHERE job_id = %s
                """,
                (job_id,),
            )
            return cur.fetchone()


def _format_wakeup(job: dict) -> str:
    short = job["job_id"][:8]
    job_type = job["job_type"]
    status = job["status"]
    original = job.get("original_text") or "（无原始请求记录）"
    result = job.get("result")
    error = job.get("error")

    if isinstance(result, str):
        try:
            result = json.loads(result)
        except (json.JSONDecodeError, ValueError):
            pass

    lines = [
        f"[系统] 后台任务 {job_type} 已完成（job_id={short}, status={status}）。",
        f'原用户请求："{original}"',
    ]
    if status == "done" and result:
        lines.append(f"结果概要：{json.dumps(result, ensure_ascii=False)}")
        lines.append(
            "请按用户原请求继续处理（业务明细在各专用表，如企查查→qcc_scrape_records，"
            "OCR→financial_reports；用 mysql_query 查）。"
        )
    elif status == "failed":
        lines.append(f"⚠️ 任务失败：{error or '未知错误'}")
        lines.append("请告知用户失败原因，并建议重试或换种方式。")
    else:
        lines.append(f"任务最终状态：{status}。请告知用户。")
    return "\n".join(lines)


async def handle_job_done(data: dict) -> dict:
    """Worker → POST /internal/job-done {"job_id": ...}

    被 ClawWork main.py 的 endpoint 用 BackgroundTasks 调度（fire-and-forget），
    返回值不会被 worker 看到。worker 那端早就拿到 200 ack 走人了。

    主流程：查 job → 提前 ack 用户 → 注入唤醒消息到 Hermes → Agent 回复发到飞书
    → mark notified_at（启动 recovery scan 据此判断是否需要重投）。

    整个函数 wrap 在外层 try/except：未捕获异常会记 notification_error
    并尝试给用户发兜底消息。
    """
    job_id = (data.get("job_id") or "").strip()
    if not job_id:
        return {"ok": False, "error": "missing job_id"}

    try:
        return await _do_job_done(job_id)
    except Exception as e:
        logger.error(f"job-done: unexpected fatal for {job_id}: {e}", exc_info=True)
        _record_notification_error(job_id, f"fatal: {type(e).__name__}: {e}")
        # 尝试兜底通知用户（best-effort）
        try:
            job = _fetch_job(job_id)
            if job:
                await _send_job_text(
                    _job_channel(job),
                    job["caller_open_id"],
                    job.get("chat_id") or "",
                    job.get("chat_type") or "p2p",
                    f"⚠️ 后台任务 {job.get('job_type','?')} 完成后通知流程异常：{type(e).__name__}: {e}",
                )
        except Exception:
            pass
        return {"ok": False, "error": f"fatal: {e}"}


def _mark_notified(job_id: str) -> None:
    try:
        with _db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE async_jobs SET notified_at=NOW(), notification_error=NULL "
                    "WHERE job_id=%s",
                    (job_id,),
                )
                conn.commit()
    except Exception as e:
        logger.error(f"_mark_notified({job_id}): {e}")


def _record_notification_error(job_id: str, err: str) -> None:
    try:
        with _db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE async_jobs SET notification_error=%s WHERE job_id=%s",
                    (err[:2000], job_id),
                )
                conn.commit()
    except Exception as e:
        logger.error(f"_record_notification_error({job_id}): {e}")


def _job_channel(job: dict) -> str:
    conversation = (job.get("conversation") or "").strip()
    if conversation.startswith("wecom_app:") or conversation.startswith("wecom:"):
        return "wecom_app"
    params = job.get("params")
    if isinstance(params, str):
        try:
            params = json.loads(params)
        except (json.JSONDecodeError, ValueError):
            params = {}
    if isinstance(params, dict):
        channel = str(params.get("notify_channel") or "").strip().lower()
        if channel in {"wecom", "wecom_app"}:
            return "wecom_app"
    open_id = str(job.get("caller_open_id") or "")
    return "feishu" if open_id.startswith("ou_") else "wecom_app"


async def _send_job_text(channel: str, open_id: str, chat_id: str, chat_type: str, text: str) -> None:
    if channel == "wecom_app":
        if chat_type == "group":
            raise RuntimeError("wecom app job notification only supports p2p")
        from clawwork.channels.wecom_app import send_app_text_message
        await send_app_text_message(open_id, text)
        return
    from clawwork.channels.feishu import reply_text
    await reply_text(open_id, chat_id, chat_type, text)


async def _do_job_done(job_id: str) -> dict:
    try:
        job = _fetch_job(job_id)
    except Exception as e:
        logger.error(f"job-done: fetch_job({job_id}) failed: {e}")
        return {"ok": False, "error": f"db error: {e}"}

    if not job:
        return {"ok": False, "error": f"job {job_id} not found"}

    # Idempotency：已经通知过就不重复发（recovery scan 可能重投）
    if job.get("notified_at"):
        logger.info(f"job-done: {job_id[:8]} already notified at {job['notified_at']}, skip")
        return {"ok": True, "skipped": "already notified"}

    open_id = job["caller_open_id"]
    chat_id = job.get("chat_id") or ""
    chat_type = job.get("chat_type") or "p2p"
    conversation = job.get("conversation") or f"feishu:dm:{open_id}"
    channel = _job_channel(job)

    # 判定走哪个 Hermes 实例（admin vs contact）
    is_admin = open_id in settings.admin_open_ids_set
    if channel == "wecom_app":
        is_admin = is_system_admin("wecom_app", open_id)
    if is_admin or not settings.hermes_contact_gateway_url:
        gateway_url = settings.hermes_gateway_url
        gateway_token = settings.hermes_gateway_token
    else:
        gateway_url = settings.hermes_contact_gateway_url
        gateway_token = settings.hermes_contact_gateway_token

    if not gateway_url:
        _record_notification_error(job_id, "no Hermes gateway configured")
        return {"ok": False, "error": "no Hermes gateway configured"}

    wakeup = _format_wakeup(job)
    user_id = job.get("caller_user_id") or f"{channel}_{open_id}"

    instructions = (
        f"[Context] sender_open_id: {open_id}, is_admin: {'true' if is_admin else 'false'}, "
        f"chat_type: {chat_type}, channel: {channel}"
    )
    if chat_id:
        instructions += f", chat_id: {chat_id}"

    payload: dict[str, Any] = {
        "input": wakeup,
        "user": user_id,
        "instructions": instructions,
        "stream": False,
    }

    # B v2 managed history：注入 ClawWork 自管的 summary + tail，而不是让 Hermes
    # 按 conversation 自己 threading（会走 truncation:"auto" 的 100 条硬切）
    if settings.use_managed_history:
        try:
            from clawwork.conversation_store import get_history_store
            from clawwork.agent.hermes_backend import _SUMMARY_PREAMBLE
            store = get_history_store()
            summary_text, tail_msgs = store.get_for_request(
                conversation,
                tail=settings.managed_history_tail,
                render_for_hermes=True,
            )
            history: list[dict] = []
            if summary_text:
                history.append({
                    "role": "system",
                    "content": _SUMMARY_PREAMBLE + summary_text,
                })
            history.extend(tail_msgs)
            payload["conversation_history"] = history
        except Exception as e:
            logger.error(f"job-done: managed history load failed, fallback conversation mode: {e}")
            payload["conversation"] = conversation
            payload["truncation"] = "auto"
    else:
        payload["conversation"] = conversation
        payload["truncation"] = "auto"
    headers = {"Content-Type": "application/json"}
    if gateway_token:
        headers["Authorization"] = f"Bearer {gateway_token}"

    logger.info(
        f"job-done: waking Hermes for job_id={job_id[:8]} "
        f"open_id={open_id} channel={channel} conv={conversation} (is_admin={is_admin})"
    )

    # 提前给用户一条反馈，避免 Agent 整理期间（10-60s）用户毫无反馈。
    # 根据 status 区分 ✅ 成功 vs ⚠️ 失败，避免"已完成"误导用户。
    status = job.get("status") or "done"
    if status == "done":
        preack = f"✅ 后台任务「{job['job_type']}」已完成，正在整理结果…"
    elif status == "failed":
        preack = f"⚠️ 后台任务「{job['job_type']}」失败，正在整理失败原因…"
    else:
        preack = f"后台任务「{job['job_type']}」结束（status={status}），正在处理…"
    try:
        await _send_job_text(channel, open_id, chat_id, chat_type, preack)
    except Exception as e:
        logger.warning(f"job-done: pre-ack reply failed (ignore): {e}")

    # 用非 stream 拿 final response（简单起见）；超时按 SSE idle 配置但放更宽
    timeout = max(settings.hermes_sse_idle_seconds * 2, 600)
    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            resp = await client.post(
                f"{gateway_url.rstrip('/')}/v1/responses",
                json=payload,
                headers=headers,
            )
        resp.raise_for_status()
        body = resp.json()
    except Exception as e:
        logger.error(f"job-done: Hermes call failed: {e}", exc_info=True)
        await _send_job_text(channel, open_id, chat_id, chat_type, f"⚠️ 后台任务已完成，但 Agent 唤醒失败：{e}\n{wakeup}")
        _record_notification_error(job_id, f"hermes call failed: {e}")
        # 不 mark notified_at — 让 recovery scan 有机会重试
        return {"ok": False, "error": f"hermes call failed: {e}"}

    # 提取 final assistant text
    reply_text_content = _extract_final_text(body)
    if not reply_text_content.strip():
        reply_text_content = f"后台任务 {job['job_type']} 已完成，但 Agent 没有产生回复。\n概要：{wakeup}"

    # B v2：把这一轮 wakeup + assistant reply 写回 store 并触发 summary
    if settings.use_managed_history:
        try:
            from clawwork.conversation_store import get_history_store
            from clawwork.summary_worker import schedule_summary
            store = get_history_store()
            new_msgs: list[dict] = [
                {"role": "user", "content": wakeup},
                {"role": "assistant", "content": reply_text_content},
            ]
            store.append(conversation, new_msgs)
            schedule_summary(conversation)
        except Exception as e:
            logger.warning(f"job-done: managed history append failed (non-fatal): {e}")

    await _send_job_text(channel, open_id, chat_id, chat_type, reply_text_content)
    _mark_notified(job_id)
    return {"ok": True, "delivered_chars": len(reply_text_content)}


def _find_unnotified_jobs(limit: int = 50) -> list:
    """启动时扫描已 done 但未通知的 job（ClawWork 上次重启中断丢失的）"""
    try:
        with _db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT job_id FROM async_jobs "
                    "WHERE status='done' AND notified_at IS NULL "
                    "ORDER BY completed_at ASC LIMIT %s",
                    (limit,),
                )
                return [r["job_id"] for r in cur.fetchall()]
    except Exception as e:
        logger.error(f"_find_unnotified_jobs: {e}")
        return []


def _count_unnotified_jobs() -> int:
    try:
        with _db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*) AS c FROM async_jobs WHERE status='done' AND notified_at IS NULL"
                )
                row = cur.fetchone()
                return int(row["c"] if row else 0)
    except Exception:
        return 0


async def recovery_scan() -> None:
    """ClawWork 启动时调用：把丢失的 wakeup 补发。

    场景：worker 已写完 status=done 并调 webhook，但 ClawWork 处理 wakeup 中
    进程被杀 → notified_at 为 NULL → 用户永远收不到结果。

    limit=50 一次最多处理 50 条；若超出会报 warning 提示运维检查。
    """
    total = _count_unnotified_jobs()
    if total == 0:
        return
    if total > 50:
        logger.error(
            f"recovery_scan: {total} unnotified jobs exceeds batch limit 50 — "
            f"请排查为何积压过多（可能 Hermes 持续故障）"
        )
    ids = _find_unnotified_jobs(limit=50)
    logger.warning(f"recovery_scan: re-delivering {len(ids)}/{total} unnotified jobs")
    for jid in ids:
        try:
            await _do_job_done(jid)
        except Exception as e:
            logger.error(f"recovery_scan: {jid} failed: {e}")


def _extract_final_text(body: dict) -> str:
    for item in body.get("output", []) or []:
        if item.get("type") == "message":
            for c in item.get("content", []) or []:
                if c.get("type") == "output_text":
                    return c.get("text", "")
    return ""
