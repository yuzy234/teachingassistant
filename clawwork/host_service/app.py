"""
OpenClaw Instance Host Service

Lightweight HTTP service running on each OpenClaw host machine.
Manages the local lifecycle of user OpenClaw instances:
- Create config directories from template
- Start/stop systemd user services
- Health check instances

Deploy on each machine that hosts OpenClaw instances.

Usage:
    pip install fastapi uvicorn
    uvicorn clawwork.host_service.app:app --host 0.0.0.0 --port 9100
"""

import asyncio
import json
import logging
import os
import subprocess
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("host-service")

# Configuration via environment variables
FAMILIES_BASE_DIR = os.environ.get(
    "OPENCLAW_FAMILIES_DIR",
    os.path.expanduser("~/.openclaw-families"),
)
TEMPLATE_DIR = os.path.join(FAMILIES_BASE_DIR, "template")
OPENCLAW_BIN = os.environ.get(
    "OPENCLAW_BIN",
    "/usr/bin/openclaw",
)
SYSTEMD_USER_DIR = os.path.expanduser("~/.config/systemd/user")
# Node.js PATH (inherited from the environment, but can be overridden)
NODE_PATH_ENV = os.environ.get(
    "OPENCLAW_NODE_PATH",
    "/home/ubuntu/.local/bin:/home/ubuntu/.npm-global/bin:/home/ubuntu/bin:"
    "/home/ubuntu/.volta/bin:/home/ubuntu/.asdf/shims:/home/ubuntu/.bun/bin:"
    "/home/ubuntu/.nvm/current/bin:/home/ubuntu/.fnm/current/bin:"
    "/home/ubuntu/.local/share/pnpm:/usr/local/bin:/usr/bin:/bin",
)

app = FastAPI(title="OpenClaw Instance Host Service")


# ------------------------------------------------------------------
# Request models
# ------------------------------------------------------------------

class CreateInstanceRequest(BaseModel):
    user_id: str
    port: int
    token: str
    user_context: Optional[dict] = None  # arbitrary user metadata for MEMORY.md
    channel: Optional[str] = None


# ------------------------------------------------------------------
# Endpoints
# ------------------------------------------------------------------

@app.post("/instances")
async def create_instance(req: CreateInstanceRequest):
    """Create config directory and systemd service for a family instance."""
    family_dir = os.path.join(FAMILIES_BASE_DIR, f"family-{req.user_id}")
    config_path = _instance_config_path(family_dir)
    service_path = _instance_service_path(req.user_id)

    if os.path.exists(family_dir):
        config_exists = os.path.exists(config_path)
        service_exists = os.path.exists(service_path)
        if config_exists and service_exists:
            logger.info(f"Config dir already exists: {family_dir}")
            return {"status": "exists", "family_dir": family_dir}

        logger.warning(
            "Incomplete instance detected for %s: config=%s service=%s; repairing",
            family_dir,
            config_exists,
            service_exists,
        )
        if not config_exists:
            _create_config_dir(
                family_dir,
                req.user_id,
                req.port,
                req.token,
                req.user_context,
                channel=req.channel,
            )
        if not service_exists:
            _create_systemd_service(req.user_id, req.port, req.token, family_dir)
        return {"status": "repaired", "family_dir": family_dir}

    # 1. Create directory structure
    _create_config_dir(
        family_dir,
        req.user_id,
        req.port,
        req.token,
        req.user_context,
        channel=req.channel,
    )

    # 2. Create systemd service file
    _create_systemd_service(req.user_id, req.port, req.token, family_dir)

    return {"status": "created", "family_dir": family_dir}


@app.post("/instances/{user_id}/start")
async def start_instance(user_id: str):
    """Start an OpenClaw family instance."""
    service_name = f"openclaw-family-{user_id}"

    # Reload and start
    proc = subprocess.run(
        ["systemctl", "--user", "daemon-reload"],
        capture_output=True, text=True,
    )
    if proc.returncode != 0:
        raise HTTPException(500, f"daemon-reload failed: {proc.stderr}")

    proc = subprocess.run(
        ["systemctl", "--user", "enable", service_name],
        capture_output=True, text=True,
    )
    if proc.returncode != 0:
        logger.warning(f"enable failed for {service_name}: {proc.stderr}")

    proc = subprocess.run(
        ["systemctl", "--user", "start", service_name],
        capture_output=True, text=True,
    )
    if proc.returncode != 0:
        raise HTTPException(500, f"start failed: {proc.stderr}")

    # Wait for ready
    family_dir = os.path.join(FAMILIES_BASE_DIR, f"family-{user_id}")
    port = _read_port_from_config(family_dir)
    await _wait_for_ready(port)

    return {"status": "running", "service": service_name}


@app.post("/instances/{user_id}/stop")
async def stop_instance(user_id: str):
    """Stop an OpenClaw family instance."""
    service_name = f"openclaw-family-{user_id}"

    proc = subprocess.run(
        ["systemctl", "--user", "stop", service_name],
        capture_output=True, text=True,
    )
    # Don't fail if already stopped
    if proc.returncode != 0 and "not loaded" not in proc.stderr:
        logger.warning(f"stop {service_name}: {proc.stderr}")

    return {"status": "stopped", "service": service_name}


@app.get("/instances/{user_id}/health")
async def instance_health(user_id: str):
    """Check if a family instance is healthy."""
    family_dir = os.path.join(FAMILIES_BASE_DIR, f"family-{user_id}")
    if not os.path.exists(family_dir):
        raise HTTPException(404, "Instance not found")

    port = _read_port_from_config(family_dir)

    import httpx
    try:
        async with httpx.AsyncClient(timeout=3.0) as client:
            resp = await client.get(f"http://127.0.0.1:{port}/health")
            if resp.status_code in (200, 503):
                return {"status": "healthy", "port": port}
    except Exception:
        pass

    return {"status": "unhealthy", "port": port}


@app.get("/health")
async def host_health():
    """Host service health check."""
    return {"status": "ok", "families_dir": FAMILIES_BASE_DIR}


# ------------------------------------------------------------------
# Internal functions
# ------------------------------------------------------------------

def _create_config_dir(
    family_dir: str, user_id: str, port: int, token: str,
    user_context: Optional[dict] = None,
    channel: Optional[str] = None,
):
    """Create instance directory structure from template."""
    workspace_dir = os.path.join(family_dir, "workspace")
    memory_dir = os.path.join(workspace_dir, "memory")
    agent_dir = os.path.join(family_dir, "agents", "main", "agent")

    os.makedirs(memory_dir, exist_ok=True)
    os.makedirs(agent_dir, exist_ok=True)

    # OpenClaw expects config at $OPENCLAW_HOME/.openclaw/openclaw.json
    openclaw_config_dir = os.path.join(family_dir, ".openclaw")
    os.makedirs(openclaw_config_dir, exist_ok=True)

    # Write openclaw.json
    config = {
        "meta": {
            "lastTouchedVersion": "host-service",
            "lastTouchedAt": "2026-01-01T00:00:00.000Z",
        },
        "auth": {
            "profiles": {
                "moonshot:default": {
                    "provider": "moonshot",
                    "mode": "api_key",
                }
            }
        },
        "models": {
            "mode": "merge",
            "providers": {
                "moonshot": {
                    "baseUrl": "https://api.moonshot.cn/v1",
                    "api": "openai-completions",
                    "models": [
                        {
                            "id": "kimi-k2.5",
                            "name": "Kimi K2.5",
                            "reasoning": False,
                            "input": ["text"],
                            "cost": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0},
                            "contextWindow": 256000,
                            "maxTokens": 8192,
                        }
                    ],
                }
            },
        },
        "agents": {
            "defaults": {
                "model": {"primary": "moonshot/kimi-k2.5"},
                "workspace": workspace_dir,
                "maxConcurrent": 2,
                "sandbox": {
                    "mode": "all",
                    "scope": "agent",
                    "workspaceAccess": "rw",
                    "docker": {
                        "network": "bridge",
                        "readOnlyRoot": True,
                        "capDrop": ["ALL"],
                        "memory": "512m",
                        "pidsLimit": 256,
                        "extraHosts": ["host.docker.internal:host-gateway"],
                        "env": {
                            "VOICE_API_BASE": "http://host.docker.internal:5002",
                            "OPENCLAW_HOME": family_dir,
                            "TZ": "Asia/Shanghai",
                        },
                        "binds": [
                            f"{os.path.join(workspace_dir, 'skills')}:"
                            f"{os.path.join(workspace_dir, 'skills')}:ro",
                        ],
                    },
                },
            }
        },
        "tools": {
            "deny": ["write", "edit", "apply_patch", "process", "browser", "canvas", "nodes", "sessions_spawn", "subagents"],
            "sandbox": {
                "tools": {
                    "allow": ["exec", "read", "write", "edit", "apply_patch"]
                }
            },
        },
        "skills": {
            "entries": {
                "skill-creator": {"enabled": False},
            },
        },
        "gateway": {
            "port": port,
            "mode": "local",
            "bind": "loopback",
            "auth": {
                "mode": "token",
                "token": token,
            },
            "http": {
                "endpoints": {
                    "responses": {"enabled": True}
                }
            },
        },
        "plugins": {"entries": {}},
    }

    config_path = os.path.join(openclaw_config_dir, "openclaw.json")
    with open(config_path, "w") as f:
        json.dump(config, f, ensure_ascii=False, indent=2)

    # Copy SOUL.md per family (allows per-family personality customization)
    soul_src = os.path.join(TEMPLATE_DIR, "workspace", "SOUL.md")
    soul_dst = os.path.join(workspace_dir, "SOUL.md")
    if os.path.exists(soul_src) and not os.path.exists(soul_dst):
        import shutil
        shutil.copy2(soul_src, soul_dst)

    pm_agent_src = os.path.join(TEMPLATE_DIR, "workspace", "PM_AGENT.md")
    pm_agent_dst = os.path.join(workspace_dir, "PM_AGENT.md")
    if os.path.exists(pm_agent_src) and not os.path.exists(pm_agent_dst):
        import shutil
        shutil.copy2(pm_agent_src, pm_agent_dst)

    # Copy shared skills directory (not symlink — sandbox read tool can't follow symlinks outside workspace)
    skills_src = os.path.join(TEMPLATE_DIR, "workspace", "skills")
    skills_dst = os.path.join(workspace_dir, "skills")
    if os.path.exists(skills_src) and not os.path.exists(skills_dst):
        import shutil
        shutil.copytree(skills_src, skills_dst)

    # Copy knowledge directory
    knowledge_src = os.path.join(TEMPLATE_DIR, "workspace", "knowledge")
    knowledge_dst = os.path.join(workspace_dir, "knowledge")
    if os.path.exists(knowledge_src) and not os.path.exists(knowledge_dst):
        import shutil
        shutil.copytree(knowledge_src, knowledge_dst)

    # Write per-user MEMORY.md
    memory_path = os.path.join(workspace_dir, "MEMORY.md")
    memory_content = _build_initial_memory(user_id, user_context)
    with open(memory_path, "w") as f:
        f.write(memory_content)
    os.chmod(memory_path, 0o644)

    # Copy auth config from template (both legacy and new path)
    openclaw_agent_dir = os.path.join(openclaw_config_dir, "agents", "main", "agent")
    os.makedirs(openclaw_agent_dir, exist_ok=True)

    for auth_file in ["auth.json", "auth-profiles.json"]:
        src = os.path.join(TEMPLATE_DIR, "agents", "main", "agent", auth_file)
        if os.path.exists(src):
            import shutil
            # Legacy path
            dst = os.path.join(agent_dir, auth_file)
            if not os.path.exists(dst):
                shutil.copy2(src, dst)
            # New path (.openclaw/agents/main/agent/)
            dst2 = os.path.join(openclaw_agent_dir, auth_file)
            if not os.path.exists(dst2):
                shutil.copy2(src, dst2)

    # Install self-improvement hook
    hook_src = os.path.join(TEMPLATE_DIR, "workspace", "skills", "self-improvement", "hooks", "openclaw")
    if os.path.exists(hook_src):
        proc = subprocess.run(
            ["openclaw", "hooks", "install", hook_src],
            capture_output=True, text=True,
            env={**os.environ, "OPENCLAW_HOME": family_dir},
        )
        if proc.returncode == 0:
            logger.info(f"Self-improvement hook installed for family-{user_id}")
        else:
            logger.warning(f"Hook install failed for family-{user_id}: {proc.stderr}")

    # Create followup agent (shares workspace with main agent, independent session)
    proc = subprocess.run(
        [
            OPENCLAW_BIN, "agents", "add", "followup",
            "--workspace", workspace_dir,
            "--model", "moonshot/kimi-k2.5",
            "--non-interactive",
        ],
        capture_output=True, text=True,
        env={**os.environ, "OPENCLAW_HOME": family_dir, "PATH": NODE_PATH_ENV},
    )
    if proc.returncode == 0:
        logger.info(f"Followup agent created for family-{user_id}")
    else:
        logger.warning(f"Followup agent creation failed for family-{user_id}: {proc.stderr}")

    pm_proc = subprocess.run(
        [
            OPENCLAW_BIN, "agents", "add", "pm",
            "--workspace", workspace_dir,
            "--model", "moonshot/kimi-k2.5",
            "--non-interactive",
        ],
        capture_output=True, text=True,
        env={**os.environ, "OPENCLAW_HOME": family_dir, "PATH": NODE_PATH_ENV},
    )
    if pm_proc.returncode == 0:
        logger.info(f"PM agent created for family-{user_id}")
    else:
        logger.warning(f"PM agent creation failed for family-{user_id}: {pm_proc.stderr}")

    _init_pm_assets(workspace_dir, user_context, channel)

    logger.info(f"Config dir created: {family_dir}")


def _init_pm_assets(workspace_dir: str, user_context: Optional[dict], channel: Optional[str]):
    pm_data_dir = os.path.join(workspace_dir, "pm-data")
    os.makedirs(pm_data_dir, exist_ok=True)

    task_graph_path = os.path.join(pm_data_dir, "task_graph.json")
    if not os.path.exists(task_graph_path):
        with open(task_graph_path, "w") as f:
            json.dump(
                {
                    "version": 1,
                    "meta": {
                        "created_at": "2026-04-05T00:00:00+08:00",
                        "updated_at": "2026-04-05T00:00:00+08:00",
                    },
                    "requirements": [],
                    "tasks": [],
                    "events": [],
                },
                f,
                ensure_ascii=False,
                indent=2,
            )

    resolved_channel = (channel or (user_context or {}).get("channel") or "feishu").strip().lower()
    if resolved_channel in ("wecom_app", "wecom-kf"):
        resolved_channel = "wecom"

    channel_meta = {
        "feishu": {
            "user_id_field": "open_id",
            "conversation_id_field": "chat_id",
            "display_name": "飞书",
        },
        "wecom": {
            "user_id_field": "userid",
            "conversation_id_field": "agentid",
            "display_name": "企业微信",
        },
    }.get(resolved_channel, {
        "user_id_field": "user_id",
        "conversation_id_field": "conversation_id",
        "display_name": resolved_channel,
    })

    channel_config_path = os.path.join(pm_data_dir, "channel_config.json")
    if not os.path.exists(channel_config_path):
        with open(channel_config_path, "w") as f:
            json.dump(
                {
                    "version": 1,
                    "channel": resolved_channel,
                    "user_id_field": channel_meta["user_id_field"],
                    "conversation_id_field": channel_meta["conversation_id_field"],
                    "display_name": channel_meta["display_name"],
                    "updated_at": "2026-04-05T00:00:00+08:00",
                },
                f,
                ensure_ascii=False,
                indent=2,
            )


def _build_initial_memory(user_id: str, user_context: Optional[dict] = None) -> str:
    """Build initial MEMORY.md skeleton for LLM to fill."""
    lines = [f"# User {user_id}", ""]

    lines.append("## User Info")
    if user_context:
        for key, val in user_context.items():
            if val:
                lines.append(f"- {key}: {val}")
    else:
        lines.append("(pending)")
    lines.append("")

    lines.append("## Recent Events")
    lines.append("(no events yet)")
    lines.append("")
    lines.append("## Notes")
    lines.append("(no notes yet)")
    lines.append("")

    return "\n".join(lines)


def _create_systemd_service(user_id: str, port: int, token: str, family_dir: str):
    """Create a systemd user service file for the instance."""
    service_name = f"openclaw-family-{user_id}"
    service_path = _instance_service_path(user_id)

    os.makedirs(SYSTEMD_USER_DIR, exist_ok=True)

    skills_dir = os.path.join(family_dir, "workspace", "skills")
    content = f"""[Unit]
Description=OpenClaw Family {user_id}
After=network-online.target

[Service]
ExecStart={OPENCLAW_BIN} gateway --port {port} --allow-unconfigured
Restart=always
RestartSec=5
KillMode=process
Environment=HOME={os.path.expanduser("~")}
Environment=TMPDIR=/tmp
Environment="PATH={NODE_PATH_ENV}"
Environment=NODE_PATH=/usr/lib/node_modules
Environment=OPENCLAW_GATEWAY_PORT={port}
Environment=OPENCLAW_GATEWAY_TOKEN={token}
Environment=OPENCLAW_HOME={family_dir}
Environment=OPENCLAW_SERVICE_MARKER={service_name}

# Security hardening: prevent LLM from modifying skill scripts
# Mount namespace: skills directory appears read-only to the process
# (syscall filter for chmod removed — OpenClaw calls chmod internally during startup)
ReadOnlyPaths={skills_dir}

[Install]
WantedBy=default.target
"""
    with open(service_path, "w") as f:
        f.write(content)

    logger.info(f"Systemd service created: {service_path}")


def _instance_service_path(user_id: str) -> str:
    service_name = f"openclaw-family-{user_id}"
    return os.path.join(SYSTEMD_USER_DIR, f"{service_name}.service")


def _instance_config_path(family_dir: str) -> str:
    return os.path.join(family_dir, ".openclaw", "openclaw.json")


def _read_port_from_config(family_dir: str) -> int:
    """Read port from instance's openclaw.json."""
    config_path = _instance_config_path(family_dir)
    with open(config_path) as f:
        config = json.load(f)
    return config["gateway"]["port"]


async def _wait_for_ready(port: int, timeout: float = 15.0):
    """Wait until the gateway is listening (accepts TCP connections)."""
    import httpx

    deadline = asyncio.get_event_loop().time() + timeout
    url = f"http://127.0.0.1:{port}/health"

    while asyncio.get_event_loop().time() < deadline:
        try:
            async with httpx.AsyncClient(timeout=2.0) as client:
                resp = await client.get(url)
                # OpenClaw returns 503 when Control UI is missing, but gateway is up
                if resp.status_code in (200, 503):
                    logger.info(f"Instance on port {port} is ready")
                    return
        except Exception:
            pass
        await asyncio.sleep(0.5)

    raise HTTPException(504, f"Instance on port {port} not ready within {timeout}s")
