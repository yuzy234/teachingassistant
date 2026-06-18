"""
ClawWork 数据库模型
"""
from sqlalchemy import Column, String, Integer, DateTime, Text, Index, UniqueConstraint
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.sql import func

Base = declarative_base()


class UserInstance(Base):
    """用户 OpenClaw 实例表 — 端口分配 + 生命周期管理"""
    __tablename__ = "user_instances"

    id = Column(Integer, primary_key=True, autoincrement=True)
    workspace_id = Column(String(64), nullable=False, default="default", index=True,
                          comment="工作空间 ID（当前单租户固定为 default）")
    user_id = Column(String(64), nullable=False, index=True)
    host_url = Column(String(256), nullable=False, comment="Host Service URL")
    port = Column(Integer, nullable=False)
    token = Column(String(128), nullable=False)
    status = Column(String(32), nullable=False, default="created", comment="created/running/stopped")
    created_at = Column(DateTime, nullable=False, server_default=func.now())
    updated_at = Column(DateTime, nullable=False, server_default=func.now(), onupdate=func.now())
    last_active_at = Column(DateTime, nullable=True)

    __table_args__ = (
        UniqueConstraint('workspace_id', 'user_id', name='uq_workspace_user'),
        UniqueConstraint('host_url', 'port', name='uq_host_port'),
        Index('idx_instance_workspace', 'workspace_id'),
    )

    @property
    def instance_base_url(self) -> str:
        from urllib.parse import urlparse
        host = urlparse(self.host_url).hostname
        return f"http://{host}:{self.port}"

    def __repr__(self):
        return f"<UserInstance(user_id={self.user_id}, port={self.port}, status={self.status})>"


class UserBinding(Base):
    """IM 渠道与业务用户 ID 绑定表"""
    __tablename__ = "user_bindings"

    id = Column(Integer, primary_key=True, autoincrement=True)
    workspace_id = Column(String(64), nullable=False, default="default", index=True,
                          comment="工作空间 ID（当前单租户固定为 default）")
    channel = Column(String(16), nullable=False, comment="wecom/feishu")
    channel_user_id = Column(String(128), nullable=False, comment="渠道内用户 ID")
    user_id = Column(String(64), nullable=False, comment="业务用户 ID")
    created_at = Column(DateTime, nullable=False, server_default=func.now())

    __table_args__ = (
        UniqueConstraint('workspace_id', 'channel', 'channel_user_id', name='uq_workspace_channel_user'),
        Index('idx_binding_user', 'workspace_id', 'user_id'),
    )

    def __repr__(self):
        return f"<UserBinding(channel={self.channel}, channel_user_id={self.channel_user_id}, user_id={self.user_id})>"


class SystemAdminUser(Base):
    """Dynamically managed system administrators for IM channels."""
    __tablename__ = "system_admin_users"

    id = Column(Integer, primary_key=True, autoincrement=True)
    channel = Column(String(32), nullable=False, default="wecom_app", comment="wecom_app/feishu")
    userid = Column(String(128), nullable=False, comment="IM channel user id")
    name = Column(String(128), nullable=True)
    enabled = Column(Integer, nullable=False, default=1, comment="1=enabled, 0=disabled")
    source = Column(String(64), nullable=False, default="skill")
    created_at = Column(DateTime, nullable=False, server_default=func.now())
    updated_at = Column(DateTime, nullable=False, server_default=func.now(), onupdate=func.now())

    __table_args__ = (
        UniqueConstraint('channel', 'userid', name='uq_system_admin_channel_userid'),
        Index('idx_system_admin_enabled', 'channel', 'enabled'),
    )


class WorkTask(Base):
    """任务表 — 每条用户消息对应一个任务记录"""
    __tablename__ = "work_tasks"

    id = Column(String(36), primary_key=True, comment="UUID")
    workspace_id = Column(String(64), nullable=False, default="default", index=True,
                          comment="工作空间 ID（当前单租户固定为 default）")
    user_id = Column(String(64), nullable=False, index=True)
    title = Column(String(255), nullable=True, comment="从用户消息自动提取的摘要")
    status = Column(String(16), nullable=False, default="pending",
                    comment="pending/running/done/failed")
    input = Column(Text, nullable=True, comment="用户原始消息")
    result = Column(Text, nullable=True, comment="Agent 最终回复")
    channel = Column(String(16), nullable=True, comment="feishu/wecom")
    card_id = Column(String(128), nullable=True, comment="IM 卡片消息 ID（用于 patch 更新）")
    created_at = Column(DateTime, nullable=False, server_default=func.now())
    updated_at = Column(DateTime, nullable=False, server_default=func.now(), onupdate=func.now())

    __table_args__ = (
        Index('idx_task_workspace_user', 'workspace_id', 'user_id'),
        Index('idx_task_workspace_status', 'workspace_id', 'status'),
        Index('idx_task_created', 'workspace_id', 'created_at'),
    )

    def to_dict(self):
        return {
            "id": self.id,
            "workspace_id": self.workspace_id,
            "user_id": self.user_id,
            "title": self.title,
            "status": self.status,
            "input": self.input,
            "result": self.result,
            "channel": self.channel,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
        }

    def __repr__(self):
        return f"<WorkTask(id={self.id}, status={self.status})>"


class ManagedConversationHistory(Base):
    """ClawWork 自管的 per-conversation 原始 message history（append-only）。

    替代 Hermes /v1/responses 的 conversation 自动 threading。每条消息独立存储，
    get_for_request() 按 seq_no 升序取最近 N 条并保证 tool_call 配对完整。
    """
    __tablename__ = "managed_conversation_history"

    id = Column(Integer, primary_key=True, autoincrement=True)
    conversation_key = Column(String(255), nullable=False,
                              comment="e.g. 'feishu:dm:ou_xxx' / 'feishu:group:oc_xxx:ou_xxx'")
    seq_no = Column(Integer, nullable=False, comment="conversation 内递增")
    role = Column(String(16), nullable=False, comment="user / assistant / tool / system")
    content = Column(Text, nullable=True, comment="文本（assistant tool_calls-only 可为空）")
    tool_calls = Column(Text, nullable=True,
                        comment="JSON array，role=assistant 带 tool_calls 时")
    tool_call_id = Column(String(128), nullable=True,
                          comment="role=tool 时对应的 assistant.tool_calls[x].id")
    tool_name = Column(String(64), nullable=True)
    created_at = Column(DateTime, nullable=False, server_default=func.now())

    __table_args__ = (
        UniqueConstraint('conversation_key', 'seq_no', name='uq_conv_seq'),
        Index('idx_conv_seq', 'conversation_key', 'seq_no'),
    )


class ConversationSummary(Base):
    """某 conversation 被截掉的老消息的 LLM summary（以 conversation_key 为 PK，一条 row）。

    总消息数 > 240（tail 120 + 120 旧）时触发首次生成；之后每新增 50 条旧消息
    整体重生成（不递归压缩，避免 summary-of-summary 漂移）。summary_worker 异步跑，
    失败 cooldown 60s。主请求不阻塞于 summary 生成。
    """
    __tablename__ = "conversation_summary"

    conversation_key = Column(String(255), primary_key=True)
    summary = Column(Text, nullable=False, comment="aux LLM 生成的结构化摘要文本")
    covers_seq_max = Column(Integer, nullable=False,
                            comment="覆盖到 seq_no <= 此值的所有消息")
    generated_at = Column(DateTime, nullable=False,
                          server_default=func.now(), onupdate=func.now())
    attempts = Column(Integer, nullable=False, default=0)
    last_failure = Column(Text, nullable=True)
    cooldown_until = Column(DateTime, nullable=True,
                            comment="下次允许重试时间（失败冷却）")


class DingTalkOfferMessageMap(Base):
    """钉钉机器人消息与 JAgent Offer ID 的映射。

    message_id 唯一；offer_id 允许重复，因为同一个 Offer 可能对应草稿、
    截图、追问、重发预览等多条钉钉消息。
    """
    __tablename__ = "dingtalk_offer_message_map"

    id = Column(Integer, primary_key=True, autoincrement=True)
    message_id = Column(String(128), nullable=False, comment="钉钉机器人消息ID")
    offer_id = Column(String(128), nullable=False, comment="JAgent Offer process_instance_id")
    conversation_id = Column(String(255), nullable=True, comment="钉钉 openConversationId")
    message_type = Column(String(32), nullable=True, comment="draft/preview/image/clarification/file")
    title = Column(String(255), nullable=True)
    content = Column(Text, nullable=True)
    created_at = Column(DateTime, nullable=False, server_default=func.now())
    updated_at = Column(DateTime, nullable=False, server_default=func.now(), onupdate=func.now())

    __table_args__ = (
        UniqueConstraint('message_id', name='uq_dingtalk_offer_message_id'),
        Index('idx_dingtalk_offer_id', 'offer_id'),
        Index('idx_dingtalk_offer_conv', 'conversation_id'),
    )
