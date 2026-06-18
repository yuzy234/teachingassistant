"""
Task CRUD + 状态机
"""
import uuid
import logging
from typing import Optional, List
from datetime import datetime

from clawwork.database import get_db
from clawwork.models import WorkTask

logger = logging.getLogger(__name__)

DEFAULT_WORKSPACE = "default"


def create_task(
    user_id: str,
    message: str,
    channel: str,
    title: Optional[str] = None,
    workspace_id: str = DEFAULT_WORKSPACE,
) -> WorkTask:
    """Create a new pending task and return it."""
    task_id = str(uuid.uuid4())
    if not title:
        title = message[:60] + ("..." if len(message) > 60 else "")

    with get_db() as db:
        task = WorkTask(
            id=task_id,
            workspace_id=workspace_id,
            user_id=user_id,
            title=title,
            status="pending",
            input=message,
            channel=channel,
        )
        db.add(task)
        db.commit()
        db.refresh(task)
        return _detach(task)


def update_task_status(
    task_id: str,
    status: str,
    result: Optional[str] = None,
    card_id: Optional[str] = None,
) -> Optional[WorkTask]:
    with get_db() as db:
        task = db.query(WorkTask).filter_by(id=task_id).first()
        if not task:
            return None
        task.status = status
        if result is not None:
            task.result = result
        if card_id is not None:
            task.card_id = card_id
        task.updated_at = datetime.now()
        db.commit()
        db.refresh(task)
        return _detach(task)


def get_task(task_id: str) -> Optional[WorkTask]:
    with get_db() as db:
        task = db.query(WorkTask).filter_by(id=task_id).first()
        return _detach(task) if task else None


def list_tasks(
    user_id: str,
    workspace_id: str = DEFAULT_WORKSPACE,
    limit: int = 50,
    offset: int = 0,
) -> List[WorkTask]:
    with get_db() as db:
        tasks = (
            db.query(WorkTask)
            .filter_by(workspace_id=workspace_id, user_id=user_id)
            .order_by(WorkTask.created_at.desc())
            .limit(limit)
            .offset(offset)
            .all()
        )
        return [_detach(t) for t in tasks]


def _detach(task: WorkTask) -> WorkTask:
    """Access all columns before session closes (prevents DetachedInstanceError)."""
    _ = (task.id, task.workspace_id, task.user_id, task.title, task.status,
         task.input, task.result, task.channel, task.card_id,
         task.created_at, task.updated_at)
    return task
