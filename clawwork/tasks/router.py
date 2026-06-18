"""
Task REST API
GET  /tasks              → list user's tasks (auth via token)
GET  /tasks/{id}         → get single task detail
"""
import logging
from typing import Optional, List

from fastapi import APIRouter, HTTPException, Query, Depends
from pydantic import BaseModel

from clawwork.tasks.service import get_task, list_tasks
from clawwork.auth import get_current_user_id

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/tasks", tags=["tasks"])


class TaskOut(BaseModel):
    id: str
    user_id: str
    title: Optional[str]
    status: str
    input: Optional[str]
    result: Optional[str]
    channel: Optional[str]
    created_at: Optional[str]
    updated_at: Optional[str]


@router.get("", response_model=List[TaskOut])
async def list_user_tasks(
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
    user_id: str = Depends(get_current_user_id),
):
    tasks = list_tasks(user_id, limit=limit, offset=offset)
    return [TaskOut(**t.to_dict()) for t in tasks]


@router.get("/{task_id}", response_model=TaskOut)
async def get_task_detail(
    task_id: str,
    user_id: str = Depends(get_current_user_id),
):
    task = get_task(task_id)
    if not task:
        raise HTTPException(404, "Task not found")
    if task.user_id != user_id:
        raise HTTPException(403, "Forbidden")
    return TaskOut(**task.to_dict())
