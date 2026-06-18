"""
企业微信群聊管理 + 通讯录查询

群聊是单向的：应用只能发消息到群，不能接收群内消息。
群必须由应用通过 API 创建（不能用手动创建的群）。
"""

import logging
from typing import Optional

import httpx

from clawwork.channels.wecom_app import get_app_access_token

logger = logging.getLogger(__name__)

_BASE_URL = "https://qyapi.weixin.qq.com/cgi-bin"


async def create_group(
    name: str,
    owner_userid: str,
    member_userids: list[str],
    chatid: Optional[str] = None,
) -> dict:
    """
    创建群聊。至少需要 2 个成员。
    应用可见范围必须是根部门。
    """
    if owner_userid not in member_userids:
        member_userids = [owner_userid] + member_userids
    if len(member_userids) < 2:
        raise ValueError("群聊至少需要 2 个成员")

    token = await get_app_access_token()
    payload: dict = {
        "name": name[:50],
        "owner": owner_userid,
        "userlist": member_userids[:2000],
    }
    if chatid:
        payload["chatid"] = chatid[:32]

    async with httpx.AsyncClient() as client:
        resp = await client.post(
            f"{_BASE_URL}/appchat/create?access_token={token}",
            json=payload,
            timeout=10,
        )
        data = resp.json()

    if data.get("errcode", 0) != 0:
        raise RuntimeError(f"create_group failed: errcode={data.get('errcode')} errmsg={data.get('errmsg')}")

    logger.info(f"Created group '{name}' chatid={data.get('chatid')} members={len(member_userids)}")
    return data


async def update_group(
    chatid: str,
    add_userids: Optional[list[str]] = None,
    del_userids: Optional[list[str]] = None,
    name: Optional[str] = None,
    owner: Optional[str] = None,
) -> dict:
    """修改群聊（加人、踢人、改名、换群主）"""
    token = await get_app_access_token()
    payload: dict = {"chatid": chatid}
    if add_userids:
        payload["add_user_list"] = add_userids
    if del_userids:
        payload["del_user_list"] = del_userids
    if name:
        payload["name"] = name[:50]
    if owner:
        payload["owner"] = owner

    async with httpx.AsyncClient() as client:
        resp = await client.post(
            f"{_BASE_URL}/appchat/update?access_token={token}",
            json=payload,
            timeout=10,
        )
        data = resp.json()

    if data.get("errcode", 0) != 0:
        raise RuntimeError(f"update_group failed: errcode={data.get('errcode')} errmsg={data.get('errmsg')}")

    logger.info(f"Updated group {chatid}: add={add_userids} del={del_userids}")
    return data


async def send_group_message(
    chatid: str,
    content: str,
    mentioned_list: Optional[list[str]] = None,
) -> dict:
    """
    往群里发消息。
    mentioned_list: userid 列表，用 "@all" 提醒所有人。
    也可以在 content 中用 <@userid> 语法 @人。
    """
    token = await get_app_access_token()
    text_payload: dict = {"content": content[:2048]}
    if mentioned_list:
        text_payload["mentioned_list"] = mentioned_list

    payload = {
        "chatid": chatid,
        "msgtype": "text",
        "text": text_payload,
        "safe": 0,
    }

    async with httpx.AsyncClient() as client:
        resp = await client.post(
            f"{_BASE_URL}/appchat/send?access_token={token}",
            json=payload,
            timeout=10,
        )
        data = resp.json()

    if data.get("errcode", 0) != 0:
        raise RuntimeError(f"send_group_message failed: errcode={data.get('errcode')} errmsg={data.get('errmsg')}")

    return data


async def create_external_group_message_template(
    sender: str,
    chat_ids: list[str],
    content: str,
    allow_select: bool = False,
) -> dict:
    """
    给客户群/外部群创建群发任务。

    这不是 appchat/send 直发；企业微信会创建一条需要 sender 确认发送的客户群群发任务。
    """
    if not sender:
        raise ValueError("sender is required for external group message template")
    if not chat_ids:
        raise ValueError("chat_ids is required for external group message template")

    token = await get_app_access_token()
    payload = {
        "chat_type": "group",
        "chat_id_list": chat_ids,
        "sender": sender,
        "allow_select": allow_select,
        "text": {"content": content[:4000]},
    }

    async with httpx.AsyncClient() as client:
        resp = await client.post(
            f"{_BASE_URL}/externalcontact/add_msg_template?access_token={token}",
            json=payload,
            timeout=10,
        )
        data = resp.json()

    if data.get("errcode", 0) != 0:
        raise RuntimeError(
            f"create_external_group_message_template failed: "
            f"errcode={data.get('errcode')} errmsg={data.get('errmsg')}"
        )

    return data


async def get_external_group_message_task(msgid: str, limit: int = 100, cursor: str = "") -> dict:
    """查询客户群群发成员任务列表。"""
    if not msgid:
        raise ValueError("msgid is required")

    token = await get_app_access_token()
    payload = {
        "msgid": msgid,
        "limit": max(1, min(int(limit or 100), 1000)),
    }
    if cursor:
        payload["cursor"] = cursor

    async with httpx.AsyncClient() as client:
        resp = await client.post(
            f"{_BASE_URL}/externalcontact/get_groupmsg_task?access_token={token}",
            json=payload,
            timeout=10,
        )
        data = resp.json()

    if data.get("errcode", 0) != 0:
        raise RuntimeError(
            f"get_external_group_message_task failed: "
            f"errcode={data.get('errcode')} errmsg={data.get('errmsg')}"
        )

    return data


async def get_external_group_message_send_result(
    msgid: str,
    userid: str,
    limit: int = 100,
    cursor: str = "",
) -> dict:
    """查询指定成员的客户群群发执行结果。"""
    if not msgid:
        raise ValueError("msgid is required")
    if not userid:
        raise ValueError("userid is required")

    token = await get_app_access_token()
    payload = {
        "msgid": msgid,
        "userid": userid,
        "limit": max(1, min(int(limit or 100), 1000)),
    }
    if cursor:
        payload["cursor"] = cursor

    async with httpx.AsyncClient() as client:
        resp = await client.post(
            f"{_BASE_URL}/externalcontact/get_groupmsg_send_result?access_token={token}",
            json=payload,
            timeout=10,
        )
        data = resp.json()

    if data.get("errcode", 0) != 0:
        raise RuntimeError(
            f"get_external_group_message_send_result failed: "
            f"errcode={data.get('errcode')} errmsg={data.get('errmsg')}"
        )

    return data


async def get_group_info(chatid: str) -> dict:
    """获取群信息：name, owner, userlist"""
    token = await get_app_access_token()
    async with httpx.AsyncClient() as client:
        resp = await client.get(
            f"{_BASE_URL}/appchat/get",
            params={"access_token": token, "chatid": chatid},
            timeout=10,
        )
        data = resp.json()

    if data.get("errcode", 0) != 0:
        raise RuntimeError(f"get_group_info failed: errcode={data.get('errcode')} errmsg={data.get('errmsg')}")

    return data.get("chat_info", {})


async def list_department_users(department_id: int = 1) -> list[dict]:
    """
    获取部门成员简要列表。
    返回 [{userid, name, department, open_userid}, ...]
    应用需要有通讯录读取权限。
    """
    token = await get_app_access_token()
    async with httpx.AsyncClient() as client:
        resp = await client.get(
            f"{_BASE_URL}/user/simplelist",
            params={"access_token": token, "department_id": department_id, "fetch_child": 1},
            timeout=10,
        )
        data = resp.json()

    if data.get("errcode", 0) != 0:
        raise RuntimeError(f"list_department_users failed: errcode={data.get('errcode')} errmsg={data.get('errmsg')}")

    return data.get("userlist", [])


async def get_user_detail(userid: str) -> dict:
    """
    获取成员详情（含 gender 字段）。
    gender: 0=未定义, 1=男, 2=女
    https://developer.work.weixin.qq.com/document/path/90196
    """
    token = await get_app_access_token()
    async with httpx.AsyncClient() as client:
        resp = await client.get(
            f"{_BASE_URL}/user/get",
            params={"access_token": token, "userid": userid},
            timeout=10,
        )
        data = resp.json()

    if data.get("errcode", 0) != 0:
        raise RuntimeError(f"get_user_detail failed: errcode={data.get('errcode')} errmsg={data.get('errmsg')}")

    return data
