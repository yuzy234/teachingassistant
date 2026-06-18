"""
ClawWork 应用配置
使用 pydantic-settings 从环境变量加载配置
"""
from pydantic_settings import BaseSettings
from pydantic import Field
from typing import Literal


class Settings(BaseSettings):
    """应用配置"""

    # Application
    app_name: str = Field(default="ClawWork", alias="APP_NAME")
    app_env: Literal["development", "staging", "production"] = Field(default="development", alias="APP_ENV")
    debug: bool = Field(default=False, alias="DEBUG")
    secret_key: str = Field(default="change-me-in-production", alias="SECRET_KEY")

    # API Server
    api_host: str = Field(default="127.0.0.1", alias="API_HOST")
    api_port: int = Field(default=5003, alias="API_PORT")
    public_base_url: str = Field(default="", alias="PUBLIC_BASE_URL")

    # Database
    database_url: str = Field(default="sqlite:///./clawwork.db", alias="DATABASE_URL")

    # Redis
    redis_url: str = Field(default="redis://localhost:6379/0", alias="REDIS_URL")

    # OpenClaw Host Service
    openclaw_host_service_url: str = Field(default="", alias="OPENCLAW_HOST_SERVICE_URL")

    # Security / JWT
    jwt_secret_key: str = Field(default="change-me-in-production", alias="JWT_SECRET_KEY")
    jwt_algorithm: str = Field(default="HS256", alias="JWT_ALGORITHM")
    jwt_expire_minutes: int = Field(default=10080, alias="JWT_EXPIRE_MINUTES")

    # Channels — 启用哪些 IM/HTTP 上层（逗号分隔）。每个值对应 clawwork/channels/<name>.py
    # 文件，要求模块内实现 `async def register(app: FastAPI) -> None` 在 lifespan 启动时
    # 注册路由 / 起后台任务。约定的可用值：feishu / wecom / wecom_app / dingtalk / 或自己新写。
    channels_enabled: str = Field(default="feishu", alias="CHANNELS_ENABLED")

    # 钉钉（CHANNELS_ENABLED 含 dingtalk 时填）
    dingtalk_client_id: str = Field(default="", alias="DINGTALK_CLIENT_ID")
    dingtalk_client_secret: str = Field(default="", alias="DINGTALK_CLIENT_SECRET")
    dingtalk_robot_code: str = Field(default="", alias="DINGTALK_ROBOT_CODE")
    dingtalk_robot_user_id: str = Field(default="", alias="DINGTALK_ROBOT_USER_ID")

    # 企业微信（微信客服）
    wecom_corp_id: str = Field(default="", alias="WECOM_CORP_ID")
    wecom_secret: str = Field(default="", alias="WECOM_SECRET")
    wecom_token: str = Field(default="", alias="WECOM_TOKEN")
    wecom_encoding_aes_key: str = Field(default="", alias="WECOM_ENCODING_AES_KEY")
    wecom_open_kfid: str = Field(default="", alias="WECOM_OPEN_KFID")

    # 企业微信（自建应用消息）
    wecom_app_secret: str = Field(default="", alias="WECOM_APP_SECRET")
    wecom_app_token: str = Field(default="", alias="WECOM_APP_TOKEN")
    wecom_app_encoding_aes_key: str = Field(default="", alias="WECOM_APP_ENCODING_AES_KEY")
    wecom_app_agent_id: str = Field(default="", alias="WECOM_APP_AGENT_ID")
    wecom_admin_user_ids: str = Field(default="", alias="WECOM_ADMIN_USER_IDS")

    # 飞书
    feishu_app_id: str = Field(default="", alias="FEISHU_APP_ID")
    feishu_app_secret: str = Field(default="", alias="FEISHU_APP_SECRET")
    feishu_verification_token: str = Field(default="", alias="FEISHU_VERIFICATION_TOKEN")
    feishu_encrypt_key: str = Field(default="", alias="FEISHU_ENCRYPT_KEY")

    # 飞书 Bot 识别（群消息 @bot 过滤）
    feishu_bot_open_id: str = Field(default="", alias="FEISHU_BOT_OPEN_ID")
    feishu_bot_name: str = Field(default="", alias="FEISHU_BOT_NAME")

    # 飞书 WS 看门狗（lark-oapi 假死自愈）
    # idle_seconds: 多久无入站事件就重启，默认 1 小时
    # grace_seconds: 启动后多久内不触发，默认 5 分钟（避免启动期误杀）
    feishu_ws_idle_seconds: int = Field(default=3600, alias="FEISHU_WS_IDLE_SECONDS")
    feishu_ws_grace_seconds: int = Field(default=300, alias="FEISHU_WS_GRACE_SECONDS")

    # 图片上传目录
    image_upload_dir: str = Field(default="/home/invest/workspace/uploads", alias="IMAGE_UPLOAD_DIR")

    # 文件下载目录（nginx /downloads/ 路由映射的目录）
    file_outputs_dir: str = Field(default="/home/invest/workspace/outputs", alias="FILE_OUTPUTS_DIR")

    # 管理员白名单（逗号分隔的 open_id 列表）
    admin_open_ids: str = Field(default="", alias="ADMIN_OPEN_IDS")

    # OCR 触发关键词（逗号分隔）
    ocr_trigger_keywords: str = Field(default="开始识别,开始,识别,OCR,OK,好了,就这些,处理吧,开始处理", alias="OCR_TRIGGER_KEYWORDS")

    # 规则未命中后的 LLM 意图识别
    intent_llm_enabled: bool = Field(default=True, alias="INTENT_LLM_ENABLED")
    intent_llm_timeout_seconds: float = Field(default=12.0, alias="INTENT_LLM_TIMEOUT_SECONDS")
    intent_llm_min_confidence: float = Field(default=0.72, alias="INTENT_LLM_MIN_CONFIDENCE")
    intent_llm_gateway_url: str = Field(default="", alias="INTENT_LLM_GATEWAY_URL")
    intent_llm_gateway_token: str = Field(default="", alias="INTENT_LLM_GATEWAY_TOKEN")

    # Agent Backend
    agent_backend: Literal["openclaw", "hermes"] = Field(default="openclaw", alias="AGENT_BACKEND")

    # Hermes (当 AGENT_BACKEND=hermes 时使用)
    hermes_install_dir: str = Field(default="", alias="HERMES_INSTALL_DIR")
    hermes_gateway_url: str = Field(default="", alias="HERMES_GATEWAY_URL")
    hermes_gateway_token: str = Field(default="", alias="HERMES_GATEWAY_TOKEN")
    hermes_contact_gateway_url: str = Field(default="", alias="HERMES_CONTACT_GATEWAY_URL")
    hermes_contact_gateway_token: str = Field(default="", alias="HERMES_CONTACT_GATEWAY_TOKEN")

    # ClawWork 内部 API Bearer token（/internal/* 接口鉴权；留空则不鉴权，兼容旧行为）
    internal_api_token: str = Field(default="", alias="CLAWWORK_INTERNAL_API_TOKEN")

    # Hermes response_store.db 路径（用于实现 /new 等 slash 命令，清除 conversation 映射）
    hermes_response_store_db: str = Field(default="", alias="HERMES_RESPONSE_STORE_DB")
    hermes_contact_response_store_db: str = Field(default="", alias="HERMES_CONTACT_RESPONSE_STORE_DB")

    # Hermes SSE idle 超时（秒）：超过此时长无任何 SSE 事件视为 Agent 卡死，主动取消并报错
    # 注意：admin session 长压缩单轮可能 3-7 分钟，工具调用本身可能 2-3 分钟，
    # 所以默认 480s（8 分钟）以避免误杀；调小可换更快失败感知，但有误杀风险
    hermes_sse_idle_seconds: int = Field(default=480, alias="HERMES_SSE_IDLE_SECONDS")

    # ─── 自管 conversation history（取代 Hermes truncation:auto）──────────
    # 主开关：true 时 ClawWork 自管 history（B v2 模式），false 回退到 Hermes 的 conversation+truncation
    use_managed_history: bool = Field(default=True, alias="USE_MANAGED_HISTORY")
    # 每次请求带给主 LLM 的最近 N 条原文（tail），其余靠 summary 摘要
    managed_history_tail: int = Field(default=30, alias="MANAGED_HISTORY_TAIL")
    # 老消息数 ≥ 此值才触发 summary 重新生成（首次或增量都用此阈值）
    summary_regen_min_new: int = Field(default=50, alias="SUMMARY_REGEN_MIN_NEW")
    # 调 aux LLM 总结历史用的模型（Moonshot kimi 兼容 OpenAI Chat API）
    summary_llm_base_url: str = Field(default="https://api.moonshot.cn/v1", alias="SUMMARY_LLM_BASE_URL")
    summary_llm_api_key: str = Field(default="", alias="SUMMARY_LLM_API_KEY")
    summary_llm_model: str = Field(default="kimi-k2.6", alias="SUMMARY_LLM_MODEL")

    # Logging
    log_level: str = Field(default="INFO", alias="LOG_LEVEL")

    @property
    def admin_open_ids_set(self) -> set[str]:
        if not self.admin_open_ids:
            return set()
        return {s.strip() for s in self.admin_open_ids.split(",") if s.strip()}

    @property
    def wecom_admin_user_ids_set(self) -> set[str]:
        if not self.wecom_admin_user_ids:
            return set()
        return {s.strip() for s in self.wecom_admin_user_ids.split(",") if s.strip()}

    @property
    def ocr_trigger_keywords_list(self) -> list[str]:
        if not self.ocr_trigger_keywords:
            return []
        return [s.strip() for s in self.ocr_trigger_keywords.split(",") if s.strip()]

    @property
    def channels_enabled_list(self) -> list[str]:
        if not self.channels_enabled:
            return []
        return [s.strip() for s in self.channels_enabled.split(",") if s.strip()]

    class Config:
        env_file = ".env"
        case_sensitive = False
        extra = "ignore"


settings = Settings()
