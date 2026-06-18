"""
脚本调用 steps — 确定性操作（OCR、入库、催收状态管理）
"""
import asyncio
import json
import logging
import os
from typing import Optional

logger = logging.getLogger(__name__)

# 固定脚本路径
OCR_SCRIPT_PATH = "/home/invest/.hermes/skills/haitang/financial-report-ocr/scripts/ocr.sh"
IMPORT_DB_SCRIPT = "/home/invest/.hermes/skills/haitang/financial-report-db/scripts/import_to_db.py"
COLLECTION_SCRIPT = "/home/invest/.hermes/skills/haitang/report-collection/scripts/check_collection_status.py"


async def run_ocr(image_paths: list[str], company_name: str = "", period: str = "", user_message: str = "") -> dict:
    """
    调用 OCR 脚本识别财报图片。

    Returns:
        dict with keys: statements (list), output_path, company_name, period, etc.
    """
    if not image_paths:
        raise ValueError("run_ocr: image_paths is empty")

    from clawwork.config import settings

    # 多张图片：用逗号分隔传入（ocr.sh 支持）
    file_path = ",".join(image_paths)

    env = {
        **os.environ,
        "FILE_PATH": file_path,
        "OUTPUT_FORMAT": "json",
        "OUTPUT_DIR": "/tmp/financial-report-ocr",
    }
    if company_name:
        env["COMPANY_NAME"] = company_name
    if period:
        env["REPORT_PERIOD"] = period
    if user_message.strip():
        env["FINANCIAL_OCR_USER_MESSAGE"] = user_message.strip()
    if hasattr(settings, "mysql_password") and settings.mysql_password:
        env["MYSQL_PASSWORD"] = settings.mysql_password

    logger.info(f"Running OCR on {len(image_paths)} images...")
    proc = await asyncio.create_subprocess_exec(
        "bash", OCR_SCRIPT_PATH,
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=600)

    if proc.returncode != 0:
        err = stderr.decode("utf-8", errors="replace")[-500:]
        logger.error(f"OCR script failed (rc={proc.returncode}): {err}")
        raise RuntimeError(f"OCR failed: {err}")

    out = stdout.decode("utf-8", errors="replace").strip()
    # 找最后一行 JSON（脚本可能有进度输出）
    for line in reversed(out.splitlines()):
        line = line.strip()
        if line.startswith("{"):
            try:
                return json.loads(line)
            except json.JSONDecodeError:
                continue

    logger.warning(f"OCR script stdout (last 200): {out[-200:]}")
    raise RuntimeError("OCR script returned no JSON")


async def import_to_db(ocr_output_path: str) -> dict:
    """
    把 OCR 结果入库。

    Returns:
        dict with keys: company_name, period, total_items, company_id
    """
    from clawwork.config import settings

    env = {
        **os.environ,
        "OCR_OUTPUT_PATH": ocr_output_path,
    }
    if hasattr(settings, "mysql_password") and settings.mysql_password:
        env["MYSQL_PASSWORD"] = settings.mysql_password

    logger.info(f"Importing to DB: {ocr_output_path}")
    proc = await asyncio.create_subprocess_exec(
        "python3", IMPORT_DB_SCRIPT,
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=120)

    if proc.returncode != 0:
        err = stderr.decode("utf-8", errors="replace")[-500:]
        raise RuntimeError(f"import_to_db failed: {err}")

    out = stdout.decode("utf-8", errors="replace").strip()
    for line in reversed(out.splitlines()):
        line = line.strip()
        if line.startswith("{"):
            try:
                return json.loads(line)
            except json.JSONDecodeError:
                continue

    return {"company_name": "", "period": "", "total_items": 0, "company_id": None}


async def update_collection_status(company_id: int, quarter: str, status: str):
    """更新催收状态（直接操作 MySQL）"""
    try:
        import aiomysql  # type: ignore
        from clawwork.config import settings

        async with aiomysql.connect(
            host="127.0.0.1", port=3306,
            user="root", password=settings.mysql_password,
            db="haitang", charset="utf8mb4",
        ) as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "UPDATE collection_status SET status=%s, updated_at=NOW() "
                    "WHERE company_id=%s AND quarter=%s",
                    (status, company_id, quarter),
                )
                if cur.rowcount == 0:
                    await cur.execute(
                        "INSERT INTO collection_status (company_id, quarter, status, updated_at) "
                        "VALUES (%s, %s, %s, NOW())",
                        (company_id, quarter, status),
                    )
            await conn.commit()
        logger.info(f"Collection status updated: company_id={company_id}, quarter={quarter}, status={status}")
    except Exception as e:
        logger.error(f"update_collection_status failed: {e}")
        raise


async def get_pending_companies(quarter: str) -> dict:
    """
    获取待催收企业列表。

    Returns:
        {
            "quarter": "2026Q1",
            "should_first_contact": [...],
            "should_remind": [...],
        }
    """
    env = {
        **os.environ,
        "QUARTER": quarter,
        "OUTPUT_FORMAT": "json",
    }
    from clawwork.config import settings
    if hasattr(settings, "mysql_password") and settings.mysql_password:
        env["MYSQL_PASSWORD"] = settings.mysql_password

    proc = await asyncio.create_subprocess_exec(
        "python3", COLLECTION_SCRIPT,
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=60)

    if proc.returncode != 0:
        err = stderr.decode("utf-8", errors="replace")[-300:]
        raise RuntimeError(f"get_pending_companies failed: {err}")

    out = stdout.decode("utf-8", errors="replace").strip()
    for line in reversed(out.splitlines()):
        line = line.strip()
        if line.startswith("{"):
            try:
                return json.loads(line)
            except json.JSONDecodeError:
                continue

    return {"quarter": quarter, "should_first_contact": [], "should_remind": []}


async def mark_contacted(company_id: int, quarter: str):
    """标记已催收"""
    await update_collection_status(company_id, quarter, "contacted")


def get_current_quarter() -> str:
    """根据当前月份计算季度，如 2026Q1"""
    from datetime import datetime
    now = datetime.now()
    q = (now.month - 1) // 3 + 1
    return f"{now.year}Q{q}"
