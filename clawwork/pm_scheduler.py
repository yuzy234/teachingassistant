import os
"""
PM 主动追人定时器

定期扫描所有 WeCom PM 实例的 task_graph.json，
对需要追进度的 task 主动私聊 owner。
"""

import asyncio
import glob
import json
import logging
import sys

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

logger = logging.getLogger(__name__)

TZ_SHANGHAI = timezone(timedelta(hours=8))
_FAMILIES_DIR = "/home/ubuntu/.openclaw-clawwork"
_CHECK_INTERVAL_SECONDS = 300  # 每5分钟检查一次
_FOLLOWUP_COOLDOWN_HOURS = 12  # fallback 追问冷却期（无 next_action_at 时）
_SCHEDULED_COOLDOWN_HOURS = 1  # LLM 调度追问冷却期（有 next_action_at 时，与 LLM 最小间隔一致）
_STALE_HOURS = 24  # 超过这个时间没更新就追
_DAILY_REPORT_HOURS = [9, 18]  # 每天几点群播报
_ACTIVE_STATUSES = {"assigned", "ack_pending", "in_progress", "blocked"}
_ACTIVE_PROJECT_STATUSES = {"intaking", "clarifying", "planned", "executing", "blocked", "at_risk"}

# Proactive gap cooldown: how long to wait before raising the same type of issue again
_GAP_COOLDOWN_HOURS = {
    "unassigned_tasks": 24,    # 每天最多提一次
    "stale_decision": 48,     # 两天提一次
    "stale_dependency": 48,
    "no_deadline": 72,        # 三天提一次，别太烦
    "stale_project": 48,
}
_SCHEDULER_STATE_FILE = "scheduler_state.json"

# Gender cache: userid -> gender (0=未定义, 1=男, 2=女)
_gender_cache: dict[str, int] = {}

_NICKNAME_RULES = """\
## 称呼规则
消息中提到负责人时，不要叫全名，按以下规则称呼：
- 男性：去姓加"哥"（苏志伟→志伟哥，欧阳明→明哥）
- 女性：去姓加"姐"（王小红→小红姐）
- 性别未知且名字三字及以上：去姓（苏志伟→志伟）
- 性别未知且名字两字及以下：直接叫全名"""


async def _get_gender(owner_userid: str) -> int:
    """获取用户性别，带缓存。返回 0=未定义, 1=男, 2=女"""
    clean_id = _strip_wecom_prefix(owner_userid)
    if clean_id in _gender_cache:
        return _gender_cache[clean_id]
    try:
        from clawwork.channels.wecom_group import get_user_detail
        detail = await get_user_detail(clean_id)
        gender = detail.get("gender", 0)
        _gender_cache[clean_id] = gender
        return gender
    except Exception as e:
        logger.warning(f"Failed to get gender for {clean_id}: {e}")
        _gender_cache[clean_id] = 0
        return 0


def _gender_label(gender: int) -> str:
    return {1: "男", 2: "女"}.get(gender, "未知")


def _now() -> datetime:
    return datetime.now(TZ_SHANGHAI)


def _parse_iso(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value)
        # Ensure tz-aware: if naive, assume Shanghai timezone to match _now()
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=TZ_SHANGHAI)
        return dt
    except (ValueError, TypeError):
        return None


def _find_pm_stores() -> list[tuple[str, Path]]:
    """Find all WeCom PM family instances that have task_graph.json"""
    if not os.path.isdir(_FAMILIES_DIR):
        return []
    stores = []
    pattern = f"{_FAMILIES_DIR}/family-wecom_app_*/workspace/pm-data/task_graph.json"
    for path_str in glob.glob(pattern):
        path = Path(path_str)
        family_dir = path.parent.parent.parent.name  # family-wecom_app_1000003
        user_id = family_dir.replace("family-", "")
        stores.append((user_id, path))
    return stores


def _load_store(path: Path) -> dict | None:
    try:
        raw = path.read_text(encoding="utf-8").strip()
        return json.loads(raw) if raw else None
    except PermissionError:
        return None  # 无读权限，静默跳过
    except Exception as e:
        logger.error(f"Failed to load PM store {path}: {e}")
        return None


def _load_scheduler_state(store_path: Path) -> dict:
    state_path = store_path.parent / _SCHEDULER_STATE_FILE
    if state_path.exists():
        try:
            return json.loads(state_path.read_text(encoding="utf-8").strip()) or {}
        except Exception:
            pass
    return {}


def _save_scheduler_state(store_path: Path, state: dict) -> None:
    state_path = store_path.parent / _SCHEDULER_STATE_FILE
    try:
        state_path.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception as e:
        logger.error(f"Failed to save scheduler state: {e}")


def _gap_on_cooldown(state: dict, gap_type: str) -> bool:
    """Check if we recently raised this type of gap."""
    last_sent = state.get("last_proactive", {}).get(gap_type)
    if not last_sent:
        return False
    last_dt = _parse_iso(last_sent)
    if not last_dt:
        return False
    cooldown = _GAP_COOLDOWN_HOURS.get(gap_type, 24)
    return (_now() - last_dt) < timedelta(hours=cooldown)


def _record_gap_sent(state: dict, gap_type: str) -> None:
    """Record that we sent a proactive message for this gap type."""
    state.setdefault("last_proactive", {})[gap_type] = _now().isoformat(timespec="seconds")


def _tasks_needing_followup(data: dict) -> list[dict]:
    """Find tasks that need proactive follow-up.

    Three trigger conditions:
    1. first_contact: never followed up before — let LLM decide what to do
    2. scheduled: LLM previously set next_action_at and it's now due
    3. fallback_stale: no next_action_at set and 24h+ without activity
    """
    now = _now()
    tasks_to_chase = []

    for task in data.get("tasks", []):
        status = task.get("main_status", "")
        if status not in _ACTIVE_STATUSES:
            continue

        owner = task.get("owner", {})
        owner_userid = owner.get("user_id", "")
        owner_name = owner.get("name", "")

        # Skip tasks without real owner
        if not owner_userid or owner_name == "owner_pending":
            continue

        # Hard safety net: don't chase if we asked very recently (cooldown)
        last_agent_q = _parse_iso(task.get("followup", {}).get("last_agent_question_at"))
        next_action = _parse_iso(task.get("followup", {}).get("next_action_at"))

        # Use shorter cooldown for LLM-scheduled tasks, longer for fallback
        cooldown_hours = _SCHEDULED_COOLDOWN_HOURS if next_action else _FOLLOWUP_COOLDOWN_HOURS
        if last_agent_q and (now - last_agent_q) < timedelta(hours=cooldown_hours):
            continue

        reason = None

        # First contact: never followed up before, let LLM decide
        if not last_agent_q:
            reason = "first_contact"

        # Primary trigger: LLM-scheduled check time has arrived
        if not reason and next_action and now >= next_action:
            reason = "scheduled"

        # Fallback trigger: never had next_action_at set and stale for 24h+
        if not next_action and not reason:
            last_reply = _parse_iso(task.get("followup", {}).get("last_user_reply_at"))
            last_update_at = _parse_iso(task.get("updated_at"))
            candidates = [dt for dt in (last_reply, last_update_at) if dt is not None]
            latest_activity = max(candidates) if candidates else None
            if latest_activity and (now - latest_activity) > timedelta(hours=_STALE_HOURS):
                reason = "fallback_stale"

        if reason:
            tasks_to_chase.append({**task, "_followup_reason": reason})

    return tasks_to_chase


async def _run_pm_ops_sync(store_path: Path, args: list[str]) -> str:
    """Run pm_ops.py synchronously for the given store"""
    script = store_path.parent.parent / "skills" / "project-pm-ops" / "scripts" / "pm_ops.py"
    if not script.exists():
        logger.warning(f"pm_ops.py not found at {script}")
        return ""

    cmd = ["python3", str(script), "--store", str(store_path)] + args
    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await proc.communicate()
        if proc.returncode != 0:
            logger.error(f"pm_ops failed: {stderr.decode()}")
            return ""
        return stdout.decode("utf-8", errors="replace").strip()
    except Exception as e:
        logger.error(f"Failed to run pm_ops: {e}")
        return ""


def _strip_wecom_prefix(user_id: str) -> str:
    """Strip 'wecom_' prefix from scoped user IDs for WeCom API calls."""
    if user_id.startswith("wecom_"):
        return user_id[6:]
    return user_id


async def _send_followup_message(owner_userid: str, message: str) -> bool:
    """Send a private message to a user via WeCom app"""
    from clawwork.channels.wecom_app import safe_send_app_text_message
    # R3-2: WeCom API needs raw userid without scoping prefix
    return await safe_send_app_text_message(_strip_wecom_prefix(owner_userid), message)


async def _humanize_followup(user_id: str, task: dict, raw_prompt: str) -> str:
    """Use LLM to humanize the follow-up message"""
    try:
        from clawwork.openclaw.client import call_openclaw
        from clawwork.instance_manager import get_instance_manager

        # Ensure instance is running
        mgr = get_instance_manager()
        await mgr.get_instance(user_id)

        # Get owner gender for nickname rules
        owner_uid = task.get("owner", {}).get("user_id", "")
        owner_name = task.get("owner", {}).get("name", "")
        gender_hint = ""
        if owner_uid:
            gender = await _get_gender(owner_uid)
            gender_hint = f"\n\n## 负责人信息\n- 姓名：{owner_name}（性别：{_gender_label(gender)}）\n\n{_NICKNAME_RULES}\n"

        # If the raw prompt is a confirmation-seeking question (ends with ？), preserve that tone
        is_question = raw_prompt.rstrip().endswith("？")
        question_rule = (
            "\n- 重要：原文是向管理者的请示性问句，输出必须保持疑问语气、以问号结尾，不能改成陈述句"
            if is_question else ""
        )

        prompt = (
            "【PM 追进度任务】\n"
            f"你需要私聊追一个人的任务进度。以下是系统生成的追问建议：\n\n"
            f"{raw_prompt}\n\n"
            "## 回复要求\n"
            "- 像一个同事在微信里自然地问进度，不是系统通知\n"
            "- 简短友好，1-3句话\n"
            "- 不要暴露系统字段或任务ID\n"
            f"- 直接输出要发给对方的消息内容"
            f"{question_rule}"
            f"{gender_hint}"
        )
        reply, _ = await call_openclaw(user_id, prompt, agent="pm", channel="wecom")
        if reply and len(reply.strip()) > 5:
            return reply.strip()
    except Exception as e:
        logger.error(f"Failed to humanize followup: {e}")

    # Fallback: use raw prompt (already pretty good from pm_ops)
    return raw_prompt


async def _send_group_broadcast(chatid: str, content: str, mentioned: list[str] | None = None):
    """Send a message to a project group"""
    from clawwork.channels.wecom_group import send_group_message
    try:
        await send_group_message(chatid, content, mentioned_list=mentioned)
    except Exception as e:
        logger.error(f"Failed to send group broadcast to {chatid}: {e}")



async def _check_git_for_project(data: dict, project: dict) -> dict:
    """Check git activity for a project, return {by_member, total_commits, repos}"""
    git_repos = project.get("git_repos", [])
    if not git_repos:
        return {}

    try:
        from clawwork.git_activity import check_project_git_activity
        # Build user mapping from project members
        members = project.get("members", [])
        user_mapping = {}
        for m in members:
            wecom_id = m.get("wecom_userid", "")
            name = m.get("name", "")
            if wecom_id and name:
                user_mapping[wecom_id] = name
        # Also check repo-level mappings
        for repo in git_repos:
            repo_map = repo.get("user_mapping", {})
            user_mapping.update(repo_map)

        result = await check_project_git_activity(
            git_repos=git_repos,
            user_mapping=user_mapping,
            since_hours=48,
        )
        if result.get("total_commits", 0) > 0:
            logger.info(f"Git activity for {project['id']}: {result['total_commits']} commits from {result.get('active_authors', [])}")
        return result
    except Exception as e:
        logger.error(f"Git activity check failed for project {project['id']}: {e}")
        return {}



async def _assemble_context(data: dict, task: dict, git_activity: dict, depth: str, store_path: Path | None = None) -> str:
    """
    Assemble layered context for LLM evaluation.

    depth='first_contact': L1 + L2 + L3  (never followed up, first evaluation)
    depth='scheduled': L1 + L2 + L3  (next_action_at triggered)
    depth='fallback_stale': L1 + L2 + L3 + L4  (full evaluation)
    """
    # -- Import pm_ops helpers --
    # When running inside clawwork, pm_ops.py is in the family skills directory
    if store_path:
        pm_ops_dir = store_path.parent.parent / "skills" / "project-pm-ops" / "scripts"
    else:
        pm_ops_dir = Path(__file__).resolve().parent.parent
    if str(pm_ops_dir) not in sys.path:
        sys.path.insert(0, str(pm_ops_dir))
    from pm_ops import (  # type: ignore
        derive_project_health,
        summarize_key_path,
        project_counts,
        assess_task_record,
    )

    project_id = task.get("project_id", "")
    project = next((p for p in data.get("projects", []) if p["id"] == project_id), None)
    now = _now()

    sections: list[str] = []

    # ── L1: Project summary ──
    if project:
        health = derive_project_health(project_id, data)
        key_path = summarize_key_path(project_id, data)
        counts = project_counts(data, project_id)
        deadline = project.get("target_deadline") or "未设置"
        members = project.get("members", [])
        member_names = ", ".join(m.get("name", "?") for m in members) or "未分配"

        sections.append(
            f"## 项目概况\n"
            f"- 项目：{project.get('title', '?')}\n"
            f"- 目标：{project.get('objective', '未填写')}\n"
            f"- 截止：{deadline}\n"
            f"- 阶段：{project.get('status', '?')}\n"
            f"- 健康度：{health}\n"
            f"- 成员：{member_names}\n"
            f"- 统计：任务{counts.get('work_items', 0)}个, "
            f"决策{counts.get('decisions', 0)}个, "
            f"依赖{counts.get('dependencies', 0)}个, "
            f"风险{counts.get('risks', 0)}个\n"
            f"- 关键阻塞项：{'、'.join(key_path) if key_path else '无'}"
        )

    # ── L2: Related tasks (same owner + upstream/downstream) ──
    owner_id = task.get("owner", {}).get("user_id", "")
    task_id = task["id"]
    related_lines: list[str] = []
    for t in data.get("tasks", []):
        if t["id"] == task_id:
            continue
        if t.get("project_id") != project_id:
            continue
        is_same_owner = t.get("owner", {}).get("user_id") == owner_id
        is_dependency = task_id in (t.get("depends_on") or []) or t["id"] in (task.get("depends_on") or [])
        if is_same_owner or is_dependency:
            status = t.get("main_status", "?")
            h = t.get("health", "healthy")
            rel = "同负责人" if is_same_owner else "依赖关系"
            related_lines.append(f"- [{rel}] {t['title']} (状态:{status}, 健康:{h})")
    if related_lines:
        sections.append("## 关联任务\n" + "\n".join(related_lines[:8]))

    # ── L3: Current task (always included) ──
    assessment = assess_task_record(task)
    owner_name = task.get("owner", {}).get("name", "?")
    owner_uid = task.get("owner", {}).get("user_id", "")
    gender = await _get_gender(owner_uid) if owner_uid else 0
    gender_str = _gender_label(gender)
    latest = task.get("latest_update") or {}
    commitment = task.get("last_commitment") or {}
    deadline_str = task.get("deadline") or "未设置"

    timeline_events = task.get("timeline", [])[-3:]
    timeline_lines: list[str] = []
    for ev in timeline_events:
        ev_type = ev.get("type", "?")
        ev_at = ev.get("at", "?")
        payload = ev.get("payload", {})
        msg = payload.get("message") or payload.get("summary") or payload.get("title") or ""
        timeline_lines.append(f"  - [{ev_at}] {ev_type}: {msg[:80]}")

    sections.append(
        f"## 当前任务\n"
        f"- 标题：{task.get('title', '?')}\n"
        f"- 负责人：{owner_name}（性别：{gender_str}）\n"
        f"- 状态：{task.get('main_status', '?')}\n"
        f"- 健康度：{task.get('health', 'healthy')}\n"
        f"- 截止：{deadline_str}\n"
        f"- 进度置信度：{task.get('progress_confidence', 'unknown')}\n"
        f"- 证据等级：{task.get('evidence_level', 'E0')}\n"
        f"- 最新更新：{latest.get('summary', '暂无')}\n"
        f"- 最近承诺：{commitment.get('content', '暂无')}\n"
        f"- 跟进状态：{assessment.followup_status}\n"
        f"- 风险标记：{'、'.join(assessment.risk_flags) if assessment.risk_flags else '无'}\n"
        f"- 最近时间线：\n" + ("\n".join(timeline_lines) if timeline_lines else "  暂无记录")
    )

    # ── L4: Recent activity (only for fallback_stale) ──
    if depth == "fallback_stale":
        activity_lines: list[str] = []
        # Git activity
        if git_activity:
            total = git_activity.get("total_commits", 0)
            if total > 0:
                authors = git_activity.get("active_authors", [])
                activity_lines.append(f"- Git: 近48h共{total}次提交, 活跃：{', '.join(authors)}")
                # Check if task owner has commits
                by_member = git_activity.get("by_member", {})
                if owner_id in by_member:
                    commits = by_member[owner_id]
                    summaries = "; ".join(c["message"][:40] for c in commits[:3])
                    activity_lines.append(f"- {owner_name}的提交：{summaries}")
                else:
                    activity_lines.append(f"- {owner_name}近48h无git提交")
            else:
                activity_lines.append("- Git: 近48h无提交记录")

        # Recent events from store (last 12h)
        cutoff = now - timedelta(hours=12)
        for ev in reversed(data.get("events", [])[-20:]):
            ev_at = _parse_iso(ev.get("at"))
            if ev_at and ev_at > cutoff:
                ev_type = ev.get("type", "?")
                payload = ev.get("payload", {})
                summary = payload.get("title") or payload.get("summary") or payload.get("message") or ""
                activity_lines.append(f"- [{ev.get('at', '?')}] {ev_type}: {summary[:60]}")
            if len(activity_lines) >= 10:
                break

        if activity_lines:
            sections.append("## 最近12h项目活动\n" + "\n".join(activity_lines))

    # ── Metadata ──
    sections.insert(0,
        f"# PM追人评估上下文\n"
        f"当前时间：{now.isoformat(timespec='seconds')}\n"
        f"触发原因：{'首次跟进，从未与该成员沟通过此任务' if depth == 'first_contact' else 'LLM预约检查时间到' if depth == 'scheduled' else '24h无动作兜底触发'}"
    )

    return "\n\n".join(sections)


_LLM_SYSTEM_PROMPT = """\
你是项目PM，正在决定是否需要联系任务负责人跟进进度。

根据下面的项目全局和任务上下文，做出判断并返回JSON：

```json
{
  "action": "send_message | skip | escalate_to_manager",
  "message": "直接发给对方的微信消息（action=skip时留空字符串）",
  "next_action_at": "ISO8601时间，你认为下次该检查这个任务的时间",
  "reasoning": "简短说明判断依据（1-2句话）"
}
```

## 决策指南
- **send_message**: 需要联系责任人时。message要自然像同事微信聊天，不是系统通知。1-3句话，简短友好。
- **skip**: 现在不需要追。比如：刚回复过进度、任务进展正常、非工作时间等。
- **escalate_to_manager**: 严重风险需要上报项目负责人。极少使用。

## next_action_at 设定指南（必填）
- 紧急/阻塞任务：1-2小时后
- 已发消息等回复：3-4小时后
- 正常推进中的任务：8-12小时后
- 刚收到有效进展回复：12-24小时后
- action=skip也要设next_action_at

## 注意
- 不要暴露系统字段、任务ID、健康度分数等内部信息
- 如果有git提交等证据表明对方在工作，不要催太紧
- 上班时间（9:00-18:00工作日）外不要发消息，把next_action_at设到下个工作时段
- 只返回JSON，不要有其他内容

## 称呼规则
消息中提到负责人时，不要叫全名，按以下规则称呼：
- 男性：去姓加"哥"（苏志伟→志伟哥，欧阳明→明哥）
- 女性：去姓加"姐"（王小红→小红姐）
- 性别未知且名字三字及以上：去姓（苏志伟→志伟）
- 性别未知且名字两字及以下：直接叫全名
"""


async def _llm_evaluate_task(user_id: str, context: str) -> dict:
    """
    Call LLM to decide whether to follow up on a task.
    Returns dict with action/message/next_action_at/reasoning.
    Falls back to template-based prompt on failure.
    """
    try:
        from clawwork.openclaw.client import call_openclaw
        from clawwork.instance_manager import get_instance_manager

        mgr = get_instance_manager()
        await mgr.get_instance(user_id)

        prompt = (
            f"{_LLM_SYSTEM_PROMPT}\n\n"
            f"---\n\n"
            f"{context}"
        )
        reply, _ = await call_openclaw(user_id, prompt, agent="pm", channel="wecom")
        if not reply:
            raise ValueError("Empty LLM reply")

        # Try to extract JSON from reply (may have markdown fences)
        text = reply.strip()
        result = None
        if "```" in text:
            parts = text.split("```")
            for part in parts[1:]:
                candidate = part.strip()
                if candidate.startswith("json"):
                    candidate = candidate[4:].strip()
                if candidate.startswith("{"):
                    try:
                        result = json.loads(candidate)
                        break
                    except json.JSONDecodeError:
                        continue

        if result is None:
            result = json.loads(text)

        # Validate required fields
        action = result.get("action", "skip")
        if action not in ("send_message", "skip", "escalate_to_manager"):
            action = "skip"

        next_action_at = result.get("next_action_at", "")
        if not next_action_at or not _parse_iso(next_action_at):
            # Default: 12h from now
            next_action_at = (_now() + timedelta(hours=12)).isoformat(timespec="seconds")

        # Enforce minimum interval (cooldown safety net)
        parsed_next = _parse_iso(next_action_at)
        min_next = _now() + timedelta(hours=1)
        if parsed_next and parsed_next < min_next:
            next_action_at = min_next.isoformat(timespec="seconds")

        return {
            "action": action,
            "message": result.get("message", ""),
            "next_action_at": next_action_at,
            "reasoning": result.get("reasoning", ""),
        }

    except Exception as e:
        logger.error(f"LLM evaluate failed, using fallback: {e}")
        return {
            "action": "_fallback",
            "message": "",
            "next_action_at": (_now() + timedelta(hours=12)).isoformat(timespec="seconds"),
            "reasoning": f"LLM fallback: {e}",
        }


def _project_gaps(data: dict) -> list[dict]:
    """
    Find gaps in projects that a real PM would proactively raise.
    Returns a list of {type, message, project_id, urgency, target_userid}.
    """
    now = _now()
    gaps = []

    for project in data.get("projects", []):
        if project.get("status") not in _ACTIVE_PROJECT_STATUSES:
            continue

        pid = project["id"]
        ptitle = project.get("title", "未命名项目")
        # Who is the manager? Use project owner, or the person who created the project
        manager_userid = project.get("owner", {}).get("user_id", "")

        # 1. Unassigned tasks
        unassigned = [
            t for t in data.get("tasks", [])
            if t.get("project_id") == pid
            and t.get("owner", {}).get("name") == "owner_pending"
            and t.get("main_status") not in ("done", "closed", "cancelled")
        ]
        if unassigned:
            titles = "、".join(t["title"][:20] for t in unassigned[:3])
            suffix = f"等 {len(unassigned)} 项" if len(unassigned) > 3 else ""
            gaps.append({
                "type": "unassigned_tasks",
                "message": f"项目「{ptitle}」有 {len(unassigned)} 个任务还没指定负责人：{titles}{suffix}。需要你来分配一下，不然没法推进。",
                "project_id": pid,
                "urgency": "high",
                "target_userid": manager_userid,
            })

        # 2. Open decisions with no recent activity
        stale_decisions = [
            d for d in data.get("decisions", [])
            if d.get("project_id") == pid
            and d.get("status") != "resolved"
        ]
        for dec in stale_decisions:
            dec_updated = _parse_iso(dec.get("updated_at"))
            if dec_updated and (now - dec_updated) > timedelta(hours=48):
                gaps.append({
                    "type": "stale_decision",
                    "message": f"决策「{dec.get('title', '?')}」已经两天没有进展了，这个会影响后续工作。需要谁来拍板？",
                    "project_id": pid,
                    "urgency": "medium",
                    "target_userid": manager_userid,
                })

        # 3. Open dependencies with no update
        stale_deps = [
            d for d in data.get("dependencies", [])
            if d.get("project_id") == pid
            and d.get("status") not in ("resolved", "done")
        ]
        for dep in stale_deps:
            dep_updated = _parse_iso(dep.get("updated_at"))
            if dep_updated and (now - dep_updated) > timedelta(hours=48):
                gaps.append({
                    "type": "stale_dependency",
                    "message": f"依赖「{dep.get('title', '?')}」还没解决，已经超过两天了。需要我去追对方吗？",
                    "project_id": pid,
                    "urgency": "medium",
                    "target_userid": manager_userid,
                })

        # 4. Project without deadline
        if not project.get("target_deadline"):
            gaps.append({
                "type": "no_deadline",
                "message": f"项目「{ptitle}」还没有设整体截止时间。什么时候需要交付？我好排优先级。",
                "project_id": pid,
                "urgency": "medium",
                "target_userid": manager_userid,
            })

        # 5. Project with no activity for 48h+
        proj_updated = _parse_iso(project.get("updated_at"))
        project_tasks = [t for t in data.get("tasks", []) if t.get("project_id") == pid]
        has_active_tasks = any(
            t.get("main_status") in _ACTIVE_STATUSES
            for t in project_tasks
        )
        if proj_updated and (now - proj_updated) > timedelta(hours=48) and has_active_tasks:
            gaps.append({
                "type": "stale_project",
                "message": f"项目「{ptitle}」已经两天没有任何更新了。需要我逐个追一下各负责人的进度吗？",
                "project_id": pid,
                "urgency": "low",
                "target_userid": manager_userid,
            })

    return gaps


def _get_manager_userid(data: dict) -> str:
    """Get the manager's wecom userid from project members (manager role) or project owner."""
    # Priority 1: look for explicit manager role in project members
    for project in data.get("projects", []):
        if project.get("status") not in _ACTIVE_PROJECT_STATUSES:
            continue
        for member in project.get("members", []):
            if member.get("role") in ("manager", "pm", "owner") and member.get("wecom_userid"):
                return member["wecom_userid"]

    # Priority 2: project owner field
    for project in data.get("projects", []):
        owner_id = project.get("owner", {}).get("user_id", "")
        if owner_id:
            return owner_id

    # Priority 3: the user who set up this PM instance (most recent non-pm event sender)
    for event in reversed(data.get("events", [])):
        payload = event.get("payload", {})
        from_user = payload.get("from_user_id", "")
        if from_user and not from_user.startswith("pm_"):
            return from_user
    return ""



def _scan_wiki_people(store_path: Path) -> list[dict]:
    """Scan wiki/people/ directory for known people."""
    wiki_people_dir = store_path.parent.parent / "wiki" / "people"
    people = []
    if not wiki_people_dir.exists():
        return people
    for md_file in wiki_people_dir.glob("*.md"):
        name = md_file.stem
        content = md_file.read_text(encoding="utf-8", errors="replace")
        # Try to extract wecom_userid from frontmatter
        import re
        userid_match = re.search(r"wecom_userid:\s*(\S+)", content)
        wecom_userid = userid_match.group(1) if userid_match else ""
        people.append({"name": name, "wecom_userid": wecom_userid, "source": "wiki"})
    return people


async def _auto_match_members(
    wiki_people: list[dict],
    project_members: list[dict],
) -> list[dict]:
    """
    Match known people to wecom userids.
    Tries: project.members first, then contacts API for wiki people without userid.
    """
    matched = []
    seen_ids = set()

    # First: use project.members that already have wecom_userid
    for m in project_members:
        uid = m.get("wecom_userid", "")
        if uid and uid not in seen_ids:
            matched.append({"wecom_userid": uid, "name": m.get("name", uid)})
            seen_ids.add(uid)

    # Second: for wiki people without userid, try contacts API
    unmatched_names = [
        p["name"] for p in wiki_people
        if not p.get("wecom_userid") and p["name"] not in [m.get("name") for m in matched]
    ]

    if unmatched_names:
        try:
            from clawwork.channels.wecom_group import list_department_users
            contacts = await list_department_users(department_id=1)
            contact_by_name = {c.get("name", "").strip(): c.get("userid", "") for c in contacts}
            for name in unmatched_names:
                uid = contact_by_name.get(name, "")
                if uid and uid not in seen_ids:
                    matched.append({"wecom_userid": uid, "name": name})
                    seen_ids.add(uid)
        except Exception as e:
            logger.warning(f"Failed to fetch contacts for auto-match: {e}")

    return matched


async def _auto_create_group(
    user_id: str,
    store_path: Path,
    project: dict,
    manager_userid: str,
    members: list[dict],
) -> bool:
    """Auto-create a project group and register members."""
    from clawwork.channels.wecom_group import create_group

    member_ids = [m["wecom_userid"] for m in members]
    # R3-2: Ensure all userids are raw (without wecom_ prefix) for WeCom API
    clean_manager = _strip_wecom_prefix(manager_userid)
    all_members = list(set([clean_manager] + [_strip_wecom_prefix(m) for m in member_ids]))

    if len(all_members) < 2:
        return False

    project_name = project.get("title", "项目")
    try:
        result = await create_group(
            name=f"PM-{project_name}"[:50],
            owner_userid=clean_manager,
            member_userids=all_members,
        )
        chatid = result.get("chatid", "")
        if not chatid:
            return False

        # Bind to project
        await _run_pm_ops_sync(store_path, [
            "set-group-chatid",
            "--project-id", project["id"],
            "--chatid", chatid,
        ])

        # Register all members
        for m in members:
            await _run_pm_ops_sync(store_path, [
                "register-member",
                "--project-id", project["id"],
                "--wecom-userid", m["wecom_userid"],
                "--name", m["name"],
            ])

        # Send welcome message to group
        from clawwork.channels.wecom_group import send_group_message
        welcome = (
            f"项目群「{project_name}」已建立。\n\n"
            f"我是这个项目的 PM，会帮大家追踪进度、同步信息。\n"
            f"有进展或者卡住了，直接私聊我就行。"
        )
        await send_group_message(chatid, welcome)

        # Notify manager
        await _send_followup_message(
            manager_userid,
            f"我已经为项目「{project_name}」自动建了群，拉了 {len(members)} 个成员进来。"
        )

        logger.info(f"Auto-created group for {project['id']}: chatid={chatid}, members={len(all_members)}")
        return True

    except Exception as e:
        logger.error(f"Auto-create group failed for {project['id']}: {e}")
        return False


async def check_and_followup():
    """Main check cycle: scan all PM stores and follow up via LLM decisions"""
    stores = _find_pm_stores()
    if not stores:
        return

    total_chased = 0
    for user_id, store_path in stores:
        data = _load_store(store_path)
        if not data:
            continue

        tasks_to_chase = _tasks_needing_followup(data)
        if not tasks_to_chase:
            continue

        logger.info(f"PM scheduler: {len(tasks_to_chase)} tasks to chase in {user_id}")

        # Check git activity for all projects in this store
        git_activity = {}
        active_projects = [p for p in data.get("projects", []) if p.get("status") in _ACTIVE_PROJECT_STATUSES]
        for proj in active_projects:
            if proj.get("git_repos"):
                git_activity = await _check_git_for_project(data, proj)
                break  # Currently support single active project per instance

        for task in tasks_to_chase:
            owner_userid = task["owner"]["user_id"]
            task_id = task["id"]
            reason = task.get("_followup_reason", "scheduled")

            # Assemble layered context for LLM
            context = await _assemble_context(data, task, git_activity, depth=reason, store_path=store_path)

            # Ask LLM to decide
            result = await _llm_evaluate_task(user_id, context)

            if result["action"] == "_fallback":
                # LLM failed — fall back to template prompt + humanize
                raw_prompt = await _run_pm_ops_sync(store_path, ["next-prompt", "--task-id", task_id])
                if not raw_prompt:
                    # Still update next_action_at to prevent infinite retry
                    retry_at = (_now() + timedelta(hours=1)).isoformat(timespec="seconds")
                    await _run_pm_ops_sync(store_path, [
                        "mark-agent-question",
                        "--task-id", task_id,
                        "--agent-id", "pm_scheduler_no_prompt",
                        "--next-action-at", retry_at,
                    ])
                    logger.warning(f"PM fallback: empty prompt for task {task_id}, retry at {retry_at}")
                    continue

                # Enrich with git activity if available
                if git_activity and owner_userid in git_activity.get("by_member", {}):
                    member_commits = git_activity["by_member"][owner_userid]
                    commit_summary = "; ".join(c["message"][:40] for c in member_commits[:3])
                    raw_prompt += f"\n\n（系统补充：该成员近48h有 {len(member_commits)} 个git提交：{commit_summary}）"
                elif git_activity and git_activity.get("total_commits", 0) > 0:
                    raw_prompt += "\n\n（系统补充：该成员近48h没有git提交记录）"

                message = await _humanize_followup(user_id, task, raw_prompt)
                sent = await _send_followup_message(owner_userid, message)
                if sent:
                    await _run_pm_ops_sync(store_path, [
                        "mark-agent-question",
                        "--task-id", task_id,
                        "--agent-id", "pm_scheduler_fallback",
                        "--next-action-at", result["next_action_at"],
                    ])
                    total_chased += 1
                    logger.info(f"PM chased (fallback) {owner_userid} for task {task_id} (reason={reason})\n  >>> {message}")
                else:
                    # Send failed — still update next_action_at with short retry interval
                    retry_at = (_now() + timedelta(minutes=30)).isoformat(timespec="seconds")
                    await _run_pm_ops_sync(store_path, [
                        "mark-agent-question",
                        "--task-id", task_id,
                        "--agent-id", "pm_scheduler_send_failed",
                        "--next-action-at", retry_at,
                    ])
                    logger.warning(f"PM send failed (fallback) for task {task_id}, retry at {retry_at}")

            elif result["action"] == "send_message":
                message = result["message"]
                if not message or len(message.strip()) < 5:
                    # Still update next_action_at to prevent infinite retry
                    await _run_pm_ops_sync(store_path, [
                        "mark-agent-question",
                        "--task-id", task_id,
                        "--agent-id", "pm_scheduler_empty_msg",
                        "--next-action-at", result["next_action_at"],
                    ])
                    logger.warning(f"LLM returned empty message for task {task_id}, skipping send")
                    continue

                sent = await _send_followup_message(owner_userid, message)
                if sent:
                    await _run_pm_ops_sync(store_path, [
                        "mark-agent-question",
                        "--task-id", task_id,
                        "--agent-id", "pm_scheduler",
                        "--next-action-at", result["next_action_at"],
                    ])
                    total_chased += 1
                    logger.info(
                        f"PM chased {owner_userid} for task {task_id} "
                        f"(reason={reason}, next={result['next_action_at']}, "
                        f"reasoning={result.get('reasoning', '')[:60]})\n  >>> {message}"
                    )
                else:
                    # Send failed — still update next_action_at with short retry interval
                    retry_at = (_now() + timedelta(minutes=30)).isoformat(timespec="seconds")
                    await _run_pm_ops_sync(store_path, [
                        "mark-agent-question",
                        "--task-id", task_id,
                        "--agent-id", "pm_scheduler_send_failed",
                        "--next-action-at", retry_at,
                    ])
                    logger.warning(f"PM send failed for task {task_id}, retry at {retry_at}")

            elif result["action"] in ("skip", "escalate_to_manager"):
                # skip or escalate: don't send to owner, but update next_action_at
                agent_id = "pm_scheduler_skip" if result["action"] == "skip" else "pm_scheduler_escalate"
                await _run_pm_ops_sync(store_path, [
                    "mark-agent-question",
                    "--task-id", task_id,
                    "--agent-id", agent_id,
                    "--next-action-at", result["next_action_at"],
                ])
                logger.info(
                    f"PM {result['action']} task {task_id} "
                    f"(next={result['next_action_at']}, reasoning={result.get('reasoning', '')[:60]})"
                )

                # For escalate, send to manager
                if result["action"] == "escalate_to_manager" and result.get("message"):
                    manager = _get_manager_userid(data)
                    if manager:
                        await _send_followup_message(manager, result["message"])
                        logger.info(f"PM escalated task {task_id} to manager {manager}\n  >>> {result['message']}")

            # Small delay between tasks to avoid rate limits
            await asyncio.sleep(2)

        # Group broadcast for risk items (use LLM context but keep rule-based broadcast)
        for project in active_projects:
            chatid = project.get("group_chatid")
            if not chatid:
                continue

            risk_tasks = [
                t for t in tasks_to_chase
                if t.get("health") in ("risk", "critical") and t.get("project_id") == project["id"]
            ]
            if risk_tasks:
                lines = [f"⚠️ 项目「{project['title']}」有 {len(risk_tasks)} 个风险任务："]
                for t in risk_tasks[:5]:
                    owner_name = t.get("owner", {}).get("name", "待定")
                    lines.append(f"- {t['title'][:30]} ({owner_name})")
                lines.append("\n各位请关注，有问题及时私聊我反馈。")
                await _send_group_broadcast(chatid, "\n".join(lines))

    if total_chased:
        logger.info(f"PM scheduler: chased {total_chased} tasks total")

    # Proactive: find project gaps and message manager (with cooldown)
    for user_id, store_path in stores:
        data = _load_store(store_path)
        if not data:
            continue

        gaps = _project_gaps(data)
        if not gaps:
            continue

        manager = _get_manager_userid(data)
        if not manager:
            logger.warning(f"No manager found for {user_id}, skipping proactive gaps")
            continue

        scheduler_state = _load_scheduler_state(store_path)
        sent_count = 0

        for gap in sorted(gaps, key=lambda g: {"high": 0, "medium": 1, "low": 2}.get(g["urgency"], 3)):
            # Skip if we recently raised this type
            if _gap_on_cooldown(scheduler_state, gap["type"]):
                continue

            target = gap.get("target_userid") or manager
            message = await _humanize_followup(user_id, {}, gap["message"])
            sent = await _send_followup_message(target, message)
            if sent:
                _record_gap_sent(scheduler_state, gap["type"])
                sent_count += 1
                logger.info(f"PM proactive: sent {gap['type']} to {target} (next reminder in {_GAP_COOLDOWN_HOURS.get(gap['type'], 24)}h)\n  >>> {message}")
            await asyncio.sleep(2)

            # Max 2 proactive messages per cycle
            if sent_count >= 2:
                break

        if sent_count:
            _save_scheduler_state(store_path, scheduler_state)

        # Auto-create project group if project has people but no group
        for project in [p for p in data.get("projects", []) if p.get("status") in _ACTIVE_PROJECT_STATUSES]:
            if project.get("group_chatid"):
                continue  # Already has a group
            if _gap_on_cooldown(scheduler_state, f"auto_group_{project['id']}"):
                continue

            # Skip projects that don't look like real projects
            title = project.get("title", "")
            objective = project.get("objective", "")
            if len(title) > 30 or title.startswith("请") or "知识库" in title or "整理" in title:
                continue  # Likely a misclassified instruction, not a real project
            if not title or title == "未命名项目":
                continue  # No clear project name yet, wait for user to name it
            if not objective and not project.get("current_scope_summary"):
                continue  # No objective or scope, too early to create group

            # Try to find members: from wiki people pages or project.members
            wiki_people = _scan_wiki_people(store_path)
            project_members = project.get("members", [])

            if not wiki_people and not project_members:
                continue  # No one to add

            # Try to match wiki people to wecom contacts
            matched_members = await _auto_match_members(wiki_people, project_members)
            if len(matched_members) < 1:
                continue  # Need at least 1 person besides the manager

            # Create group automatically
            group_created = await _auto_create_group(
                user_id, store_path, project, manager, matched_members
            )
            if group_created:
                _record_gap_sent(scheduler_state, f"auto_group_{project['id']}")
                _save_scheduler_state(store_path, scheduler_state)
                logger.info(f"PM auto-created group for project {project['id']}")


async def daily_report_broadcast():
    """Send daily report to all project groups"""
    now = _now()
    stores = _find_pm_stores()

    for user_id, store_path in stores:
        data = _load_store(store_path)
        if not data:
            continue

        for project in data.get("projects", []):
            if project.get("status") not in _ACTIVE_PROJECT_STATUSES:
                continue
            chatid = project.get("group_chatid")
            if not chatid:
                continue

            # Generate daily report
            report = await _run_pm_ops_sync(store_path, ["daily-report"])
            if report:
                header = f"📋 项目「{project['title']}」{now.strftime('%m/%d')} 日报\n\n"
                await _send_group_broadcast(chatid, header + report)
                await asyncio.sleep(1)


async def pm_followup_loop():
    """Background loop that runs follow-up checks"""
    logger.info("PM scheduler started")
    while True:
        try:
            await asyncio.sleep(_CHECK_INTERVAL_SECONDS)

            now = _now()

            # Run follow-up check every cycle
            await check_and_followup()

            # Daily report at configured hours
            if now.hour in _DAILY_REPORT_HOURS and now.minute < 10:
                await daily_report_broadcast()

        except asyncio.CancelledError:
            logger.info("PM scheduler cancelled")
            break
        except Exception as e:
            logger.error(f"PM scheduler error: {e}", exc_info=True)
            await asyncio.sleep(60)  # Wait a bit before retrying


_scheduler_task: Optional[asyncio.Task] = None


async def start_pm_scheduler():
    """Start the PM scheduler as a background task"""
    global _scheduler_task
    _scheduler_task = asyncio.create_task(pm_followup_loop())
    logger.info("PM scheduler background task started")


async def stop_pm_scheduler():
    """Stop the PM scheduler"""
    global _scheduler_task
    if _scheduler_task:
        _scheduler_task.cancel()
        try:
            await _scheduler_task
        except asyncio.CancelledError:
            pass
        _scheduler_task = None
