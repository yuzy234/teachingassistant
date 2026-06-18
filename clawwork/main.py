"""
ClawWork — 主 FastAPI 应用
"""
import asyncio
import html
import logging
import os
import re
import time
from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI, Request, Response, BackgroundTasks, UploadFile, File, Form
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles

from clawwork.config import settings
from clawwork.database import init_db
from clawwork.tasks.router import router as tasks_router
from clawwork.channels.wecom_crypto import WXBizMsgCrypt

logging.basicConfig(
    level=getattr(logging, settings.log_level.upper(), logging.INFO),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("clawwork")


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()

    # 注册启用的 channel 插件（CHANNELS_ENABLED=feishu,dingtalk,...）
    from clawwork.channels.loader import register_enabled_channels, shutdown_enabled_channels
    await register_enabled_channels(app)

    # Start PM scheduler for proactive follow-up
    from clawwork.pm_scheduler import start_pm_scheduler, stop_pm_scheduler
    await start_pm_scheduler()
    # 恢复：补发上次运行时被打断的 async_jobs wakeup（异步跑，不阻塞 startup）
    try:
        import asyncio
        from clawwork.jobs import recovery_scan
        asyncio.create_task(recovery_scan())
    except Exception as e:
        logger.warning(f"async_jobs recovery_scan schedule failed: {e}")
    logger.info(f"ClawWork started (env={settings.app_env}, channels={settings.channels_enabled})")
    yield
    await stop_pm_scheduler()
    await shutdown_enabled_channels()
    logger.info("ClawWork shutdown")


app = FastAPI(title="ClawWork", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(tasks_router, prefix="/api")
from clawwork.internal_api import router as _internal_router
app.include_router(_internal_router)


@app.get("/channels/wecom/callback")
async def wecom_verify(msg_signature: str, timestamp: str, nonce: str, echostr: str):
    if not settings.wecom_token or not settings.wecom_encoding_aes_key:
        return Response(content=echostr)
    crypto = WXBizMsgCrypt(settings.wecom_token, settings.wecom_encoding_aes_key, settings.wecom_corp_id)
    try:
        plain = crypto.verify_url(msg_signature, timestamp, nonce, echostr)
        return Response(content=plain)
    except Exception as e:
        logger.error(f"wecom verify_url failed: {e}")
        return Response(status_code=403)


@app.post("/channels/wecom/callback")
async def wecom_callback(request: Request, msg_signature: str = "", timestamp: str = "", nonce: str = ""):
    from clawwork.channels.wecom import handle_kf_event
    open_kfid = settings.wecom_open_kfid
    callback_token = ""
    try:
        body = await request.body()
        if settings.wecom_encoding_aes_key and msg_signature:
            crypto = WXBizMsgCrypt(settings.wecom_token, settings.wecom_encoding_aes_key, settings.wecom_corp_id)
            plain_xml = crypto.decrypt_msg(body.decode(), msg_signature, timestamp, nonce)
            import xml.etree.ElementTree as ET
            tree = ET.fromstring(plain_xml)
            callback_token = tree.findtext("Token", "")
    except Exception as e:
        logger.warning(f"Failed to decrypt wecom callback: {e}")
    asyncio.create_task(handle_kf_event(open_kfid, callback_token))
    return Response(content="ok")


@app.get("/channels/wecom/app/callback")
async def wecom_app_verify(msg_signature: str, timestamp: str, nonce: str, echostr: str):
    if not settings.wecom_corp_id or not settings.wecom_app_token or not settings.wecom_app_encoding_aes_key:
        logger.error("wecom app verify requested before app callback credentials were configured")
        return Response(status_code=503, content="wecom app callback not configured")
    crypto = WXBizMsgCrypt(settings.wecom_app_token, settings.wecom_app_encoding_aes_key, settings.wecom_corp_id)
    try:
        plain = crypto.verify_url(msg_signature, timestamp, nonce, echostr)
        return Response(content=plain)
    except Exception as e:
        logger.error(f"wecom app verify_url failed: {e}")
        return Response(status_code=403)


@app.post("/channels/wecom/app/callback")
async def wecom_app_callback(request: Request, msg_signature: str = "", timestamp: str = "", nonce: str = ""):
    from clawwork.channels.wecom_app import handle_app_callback
    if not settings.wecom_corp_id or not settings.wecom_app_token or not settings.wecom_app_encoding_aes_key:
        logger.error("wecom app callback received before app callback credentials were configured")
        return Response(status_code=503, content="wecom app callback not configured")
    if not msg_signature or not timestamp or not nonce:
        logger.warning("wecom app callback missing signature parameters")
        return Response(status_code=403)
    body = await request.body()
    plain_xml = body.decode("utf-8") if body else ""
    try:
        if settings.wecom_app_encoding_aes_key and msg_signature:
            crypto = WXBizMsgCrypt(settings.wecom_app_token, settings.wecom_app_encoding_aes_key, settings.wecom_corp_id)
            plain_xml = crypto.decrypt_msg(body.decode(), msg_signature, timestamp, nonce)
    except Exception as e:
        logger.warning(f"Failed to decrypt wecom app callback: {e}")
        return Response(status_code=403)
    asyncio.create_task(handle_app_callback(plain_xml))
    return Response(content="success")


def _wecom_upload_page(token: str, error: str = "", uploaded: str = "") -> str:
    safe_token = html.escape(token, quote=True)
    safe_error = html.escape(error)
    safe_uploaded = html.escape(uploaded)
    status_html = ""
    if safe_error:
        status_html = f"""
      <section class="result error">
        <div class="result-icon">!</div>
        <div>
          <h2>链接不可用</h2>
          <p>{safe_error}</p>
        </div>
      </section>"""
    elif safe_uploaded:
        status_html = f"""
      <section class="result success">
        <div class="result-icon">✓</div>
        <div>
          <h2>上传成功</h2>
          <p class="file-name">{safe_uploaded}</p>
          <p>文件已保存。请回到企业微信，下一条消息告诉我要做什么。</p>
        </div>
      </section>"""
    return f"""<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>上传文件给 Agent</title>
  <style>
    :root {{ --ink:#102b26; --paper:#f4efe6; --muted:#64746f; --line:rgba(16,43,38,.12); --amber:#f2c75c; --success:#15803d; --success-bg:#dcfce7; --error:#b42318; --error-bg:#fee4e2; }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0; min-height: 100vh; color: var(--ink);
      font-family: "Avenir Next", "PingFang SC", "Microsoft YaHei", sans-serif;
      background:
        radial-gradient(circle at 18% 16%, rgba(217,181,99,.32), transparent 28rem),
        radial-gradient(circle at 82% 20%, rgba(16,43,38,.18), transparent 30rem),
        linear-gradient(135deg,#f4efe6 0%,#eadfc9 48%,#d9c7a2 100%);
      display: grid; place-items: center; padding: 24px;
    }}
    body::before {{ content:""; position:fixed; left:-96px; top:64px; width:288px; height:288px; border-radius:999px; background:rgba(16,43,38,.15); filter:blur(48px); }}
    body::after {{ content:""; position:fixed; right:-80px; bottom:48px; width:320px; height:320px; border-radius:999px; background:rgba(242,199,92,.25); filter:blur(48px); }}
    .card {{
      position: relative; z-index: 1; width: min(640px, 100%);
      overflow: hidden; border: 1px solid rgba(255,255,255,.48);
      border-radius: 32px; background: rgba(255,255,255,.48);
      box-shadow: 0 28px 70px rgba(16,43,38,.18); backdrop-filter: blur(18px);
    }}
    .hero {{ background: var(--ink); color: white; padding: 28px 30px; position: relative; }}
    .hero::after {{ content:""; position:absolute; right:-42px; top:-52px; width:160px; height:160px; border-radius:999px; background:rgba(242,199,92,.22); filter:blur(8px); }}
    .eyebrow {{ font-size: 11px; letter-spacing: .32em; text-transform: uppercase; color: rgba(254,240,138,.86); font-weight: 900; }}
    h1 {{ margin: 10px 0 8px; font-size: 34px; line-height: 1.1; letter-spacing: -.04em; }}
    .hero p {{ margin: 0; max-width: 460px; font-size: 14px; line-height: 1.75; color: rgba(236,253,245,.72); }}
    .body {{ padding: 28px 30px 30px; }}
    input[type=file] {{
      width: 100%; padding: 18px; border: 1px dashed rgba(16,43,38,.28); border-radius: 20px;
      background: rgba(255,255,255,.72); margin-bottom: 16px; font-size: 15px;
    }}
    button {{
      width: 100%; border: 0; border-radius: 20px; background: var(--ink); color: #fff;
      padding: 15px 18px; font-size: 15px; font-weight: 900; letter-spacing: .08em;
      box-shadow: 0 14px 28px rgba(16,43,38,.22);
    }}
    button:disabled {{ cursor: not-allowed; opacity: .62; box-shadow: none; }}
    .progress {{ display:none; margin-top:18px; border-radius: 22px; border:1px solid var(--line); background:rgba(255,255,255,.62); padding:16px; }}
    .progress.visible {{ display:block; }}
    .progress-head {{ display:flex; align-items:center; justify-content:space-between; gap:12px; margin-bottom:10px; color:var(--ink); font-size:13px; font-weight:900; }}
    .progress-track {{ height:12px; overflow:hidden; border-radius:999px; background:rgba(16,43,38,.12); }}
    .progress-bar {{ height:100%; width:0%; border-radius:999px; background:linear-gradient(90deg,#f2c75c,#16a34a); transition:width .18s ease; }}
    .result {{ margin: 22px 0 0; display:flex; gap:14px; align-items:flex-start; border-radius: 24px; padding: 18px; border: 1px solid var(--line); }}
    .success {{ background: var(--success-bg); border-color: rgba(21,128,61,.22); }}
    .error {{ background: var(--error-bg); border-color: rgba(180,35,24,.22); }}
    .result-icon {{ flex:0 0 auto; display:grid; place-items:center; width:44px; height:44px; border-radius:999px; color:white; font-weight:900; font-size:24px; }}
    .success .result-icon {{ background: var(--success); }}
    .error .result-icon {{ background: var(--error); }}
    .result h2 {{ margin: 0 0 6px; font-size: 22px; line-height: 1.2; }}
    .result p {{ margin: 0; color: #33514a; line-height: 1.65; font-size: 14px; }}
    .result .file-name {{ margin-bottom: 4px; color: var(--ink); font-weight: 900; word-break: break-all; }}
    .steps {{ margin-top: 18px; display:grid; gap:10px; }}
    .step {{ display:flex; gap:10px; align-items:center; color: var(--muted); font-size: 13px; }}
    .dot {{ width: 8px; height: 8px; border-radius:999px; background: var(--amber); box-shadow:0 0 0 4px rgba(242,199,92,.22); }}
    .hint {{ margin-top: 18px; font-size: 12px; color: var(--muted); }}
    @media (max-width: 560px) {{
      body {{ padding: 14px; place-items: stretch; }}
      .card {{ border-radius: 24px; }}
      .hero, .body {{ padding: 24px 20px; }}
      h1 {{ font-size: 30px; }}
    }}
  </style>
</head>
<body>
  <main class="card">
    <section class="hero">
      <div class="eyebrow">Hagent Monitor</div>
      <h1>上传文件</h1>
      <p>将文件安全提交给投后智能体。上传完成后，回到企业微信发送处理要求。</p>
    </section>
    <section class="body">
      <form id="uploadForm" method="post" action="/wecom/upload" enctype="multipart/form-data">
        <input type="hidden" name="token" value="{safe_token}">
        <input id="fileInput" type="file" name="file" required>
        <button id="submitButton" type="submit">上传到 Agent 工作区</button>
      </form>
      <section id="progressBox" class="progress" aria-live="polite">
        <div class="progress-head">
          <span id="progressText">准备上传</span>
          <span id="progressPercent">0%</span>
        </div>
        <div class="progress-track"><div id="progressBar" class="progress-bar"></div></div>
      </section>
      <div id="resultBox">{status_html}</div>
      <div class="steps">
        <div class="step"><span class="dot"></span><span>第 1 步：选择文件并上传。</span></div>
        <div class="step"><span class="dot"></span><span>第 2 步：看到“上传成功”后，回企业微信发送处理要求。</span></div>
      </div>
      <div class="hint">链接 1 小时内有效。不要上传无关敏感文件。</div>
    </section>
  </main>
  <script>
    const form = document.getElementById('uploadForm');
    const fileInput = document.getElementById('fileInput');
    const button = document.getElementById('submitButton');
    const progressBox = document.getElementById('progressBox');
    const progressBar = document.getElementById('progressBar');
    const progressText = document.getElementById('progressText');
    const progressPercent = document.getElementById('progressPercent');
    const resultBox = document.getElementById('resultBox');

    function escapeHtml(value) {{
      return String(value).replace(/[&<>"']/g, ch => ({{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}}[ch]));
    }}

    function setProgress(percent, text) {{
      const safePercent = Math.max(0, Math.min(100, Math.round(percent)));
      progressBox.classList.add('visible');
      progressBar.style.width = safePercent + '%';
      progressPercent.textContent = safePercent + '%';
      progressText.textContent = text;
    }}

    function showSuccess(fileName) {{
      resultBox.innerHTML = `
      <section class="result success">
        <div class="result-icon">✓</div>
        <div>
          <h2>上传成功</h2>
          <p class="file-name">${{escapeHtml(fileName)}}</p>
          <p>文件已保存。请回到企业微信，下一条消息告诉我要做什么。</p>
        </div>
      </section>`;
    }}

    function showError(message) {{
      resultBox.innerHTML = `
      <section class="result error">
        <div class="result-icon">!</div>
        <div>
          <h2>上传失败</h2>
          <p>${{escapeHtml(message || '请稍后重试。')}}</p>
        </div>
      </section>`;
    }}

    form.addEventListener('submit', event => {{
      event.preventDefault();
      const file = fileInput.files && fileInput.files[0];
      if (!file) return;

      const xhr = new XMLHttpRequest();
      const data = new FormData(form);
      data.set('file', file);

      button.disabled = true;
      resultBox.innerHTML = '';
      setProgress(0, '正在准备上传');

      xhr.upload.onprogress = event => {{
        if (!event.lengthComputable) {{
          setProgress(5, '正在上传');
          return;
        }}
        const percent = event.total ? (event.loaded / event.total) * 100 : 0;
        setProgress(percent, percent >= 100 ? '正在保存文件' : '正在上传');
      }};

      xhr.onload = () => {{
        button.disabled = false;
        if (xhr.status >= 200 && xhr.status < 300) {{
          setProgress(100, '上传完成');
          try {{
            const payload = JSON.parse(xhr.responseText || '{{}}');
            showSuccess(payload.file_name || file.name);
          }} catch (err) {{
            showSuccess(file.name);
          }}
          return;
        }}
        showError(`服务器返回 ${{xhr.status}}`);
      }};

      xhr.onerror = () => {{
        button.disabled = false;
        showError('网络错误，上传未完成。');
      }};

      xhr.open('POST', form.action);
      xhr.setRequestHeader('Accept', 'application/json');
      xhr.send(data);
    }});
  </script>
</body>
</html>"""


@app.get("/wecom/upload", response_class=HTMLResponse)
async def wecom_upload_page(token: str = ""):
    from clawwork.channels.wecom_app import resolve_upload_token
    if not resolve_upload_token(token):
        return HTMLResponse(_wecom_upload_page(token, error="链接无效或已过期，请回企业微信重新发送「上传文件」。"), status_code=403)
    return HTMLResponse(_wecom_upload_page(token))


@app.post("/wecom/upload", response_class=HTMLResponse)
async def wecom_upload_submit(request: Request, token: str = Form(...), file: UploadFile = File(...)):
    from clawwork.channels.wecom_app import register_uploaded_file, resolve_upload_token, safe_send_app_text_message
    wants_json = "application/json" in (request.headers.get("accept") or "")
    from_user = resolve_upload_token(token)
    if not from_user:
        if wants_json:
            return JSONResponse({"ok": False, "error": "链接无效或已过期，请回企业微信重新发送「上传文件」。"}, status_code=403)
        return HTMLResponse(_wecom_upload_page(token, error="链接无效或已过期，请回企业微信重新发送「上传文件」。"), status_code=403)
    original_name = file.filename or "upload.bin"
    safe_name = re.sub(r"[^\w\u4e00-\u9fff.\-]", "_", original_name)[:120] or "upload.bin"
    upload_dir = os.path.join(settings.image_upload_dir, "wecom_uploads")
    os.makedirs(upload_dir, exist_ok=True)
    path = os.path.join(upload_dir, f"{int(time.time())}_{safe_name}")
    with open(path, "wb") as f:
        while True:
            chunk = await file.read(1024 * 1024)
            if not chunk:
                break
            f.write(chunk)
    count = register_uploaded_file(from_user, path, original_name)
    await safe_send_app_text_message(from_user, f"收到第 {count} 个文件（{original_name}），下一条消息告诉我要做什么。")
    if wants_json:
        return JSONResponse({"ok": True, "file_name": original_name, "count": count})
    return HTMLResponse(_wecom_upload_page(token, uploaded=original_name))


@app.post("/internal/provision")
async def provision_instance(request: Request):
    data = await request.json()
    user_id = data.get("channel_user_id") or data.get("user_id")
    if not user_id:
        from fastapi import HTTPException
        raise HTTPException(400, "user_id required")

    channel = data.get("channel")
    user_context = dict(data.get("user_context") or {})
    if channel and not user_context.get("channel"):
        user_context["channel"] = channel

    from clawwork.instance_manager import get_instance_manager
    mgr = get_instance_manager()
    info = await mgr.provision(user_id=user_id, user_context=user_context, channel=channel)
    return {"user_id": info.user_id, "base_url": info.base_url, "status": info.status, "channel": channel}


@app.get("/internal/instances")
async def list_instances():
    from clawwork.instance_manager import get_instance_manager
    mgr = get_instance_manager()
    return {"instances": mgr.get_all_instances()}


@app.post("/api/taskboard-token")
async def generate_taskboard_token(request: Request):
    data = await request.json()
    user_id = data.get("user_id")
    if not user_id:
        from fastapi import HTTPException
        raise HTTPException(400, "user_id required")
    from clawwork.auth import create_taskboard_token
    token = create_taskboard_token(user_id, expire_minutes=1440)
    return {"token": token}


_taskboard_dist = os.path.join(os.path.dirname(__file__), "..", "taskboard", "dist")
if os.path.exists(_taskboard_dist):
    app.mount("/taskboard", StaticFiles(directory=_taskboard_dist, html=True), name="taskboard")


@app.post("/internal/send")
async def internal_send(request: Request):
    """供 Hermes 实例主动发飞书消息（send_text / forward_message）"""
    from clawwork.channels.feishu_ws import handle_internal_send
    data = await request.json()
    result = await handle_internal_send(data)
    return result


@app.post("/internal/job-done")
async def internal_job_done(request: Request, background_tasks: BackgroundTasks):
    """通用 worker 完成回调：立刻 200 ack，后台异步唤醒 Agent。

    worker 调用此端点只为通知"我干完了"，不关心 Agent 响应细节。
    把 handle_job_done 放到 BackgroundTasks 里异步跑，避免 worker 那边等 10-60s
    超时（error 日志错误地显示 "failed" 但 ClawWork 其实还在处理）。
    """
    from clawwork.jobs import handle_job_done
    data = await request.json()
    job_id = (data.get("job_id") or "").strip()
    if not job_id:
        return {"ok": False, "error": "missing job_id"}
    background_tasks.add_task(handle_job_done, data)
    return {"ok": True, "queued": True, "job_id": job_id}


@app.get("/health")
async def health():
    return {"status": "ok"}


if __name__ == "__main__":
    uvicorn.run("clawwork.main:app", host=settings.api_host, port=settings.api_port, reload=settings.debug)
