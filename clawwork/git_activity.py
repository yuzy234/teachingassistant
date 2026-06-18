"""
Git 仓库活动查询 — 多平台支持

根据 repo URL 自动识别平台（GitHub/GitLab/Gitea），
查询指定用户近期的 commit 活动作为进度证据。
"""

import logging
import re
from datetime import datetime, timedelta, timezone
from typing import Optional
from urllib.parse import urlparse

import httpx

logger = logging.getLogger(__name__)

TZ_SHANGHAI = timezone(timedelta(hours=8))


def _detect_platform(url: str) -> tuple[str, str, str, str]:
    """
    从 repo URL 解析出平台类型、API base、owner、repo。

    支持格式：
    - https://github.com/owner/repo
    - https://gitlab.com/owner/repo
    - https://gitea.example.com/owner/repo
    - git@github.com:owner/repo.git
    """
    # Handle git@ SSH URLs
    ssh_match = re.match(r"git@([^:]+):(.+?)(?:\.git)?$", url)
    if ssh_match:
        host = ssh_match.group(1)
        path = ssh_match.group(2)
    else:
        parsed = urlparse(url.rstrip("/"))
        host = parsed.hostname or ""
        path = parsed.path.strip("/").removesuffix(".git")

    parts = path.split("/")
    if len(parts) < 2:
        raise ValueError(f"Cannot parse owner/repo from URL: {url}")

    owner = parts[0]
    repo = parts[1]

    if "github.com" in host:
        return "github", f"https://api.github.com", owner, repo
    elif "gitlab.com" in host:
        return "gitlab", f"https://gitlab.com", owner, repo
    else:
        # Assume Gitea or self-hosted GitLab — try Gitea API first (GitHub-compatible)
        scheme = "https"
        if url.startswith("http://"):
            scheme = "http"
        return "gitea", f"{scheme}://{host}", owner, repo


async def get_recent_commits(
    repo_url: str,
    token: str = "",
    branch: str = "main",
    author: Optional[str] = None,
    since_hours: int = 48,
) -> list[dict]:
    """
    查询 repo 近 N 小时的 commit 列表。

    返回: [{sha, message, author, date}, ...]
    """
    platform, api_base, owner, repo = _detect_platform(repo_url)
    since = (datetime.now(TZ_SHANGHAI) - timedelta(hours=since_hours)).isoformat()

    headers = {}
    if token:
        if platform == "gitlab":
            headers["PRIVATE-TOKEN"] = token
        else:
            headers["Authorization"] = f"token {token}"

    try:
        if platform == "github":
            commits = await _github_commits(api_base, owner, repo, headers, branch, author, since)
        elif platform == "gitlab":
            commits = await _gitlab_commits(api_base, owner, repo, headers, branch, author, since)
        else:
            # Gitea uses GitHub-compatible API
            commits = await _gitea_commits(api_base, owner, repo, headers, branch, author, since)

        return commits

    except Exception as e:
        logger.error(f"Failed to get commits from {repo_url}: {e}")
        return []


async def _github_commits(
    api_base: str, owner: str, repo: str,
    headers: dict, branch: str, author: Optional[str], since: str,
) -> list[dict]:
    url = f"{api_base}/repos/{owner}/{repo}/commits"
    params: dict = {"sha": branch, "since": since, "per_page": 30}
    if author:
        params["author"] = author

    async with httpx.AsyncClient() as client:
        resp = await client.get(url, headers=headers, params=params, timeout=15)
        if resp.status_code == 404:
            logger.warning(f"GitHub repo not found: {owner}/{repo}")
            return []
        resp.raise_for_status()
        data = resp.json()

    return [
        {
            "sha": c["sha"][:8],
            "message": c["commit"]["message"].split("\n")[0][:80],
            "author": c["commit"]["author"]["name"],
            "date": c["commit"]["author"]["date"],
        }
        for c in data
    ]


async def _gitlab_commits(
    api_base: str, owner: str, repo: str,
    headers: dict, branch: str, author: Optional[str], since: str,
) -> list[dict]:
    project_path = f"{owner}/{repo}"
    url = f"{api_base}/api/v4/projects/{project_path.replace('/', '%2F')}/repository/commits"
    params: dict = {"ref_name": branch, "since": since, "per_page": 30}
    if author:
        params["author"] = author

    async with httpx.AsyncClient() as client:
        resp = await client.get(url, headers=headers, params=params, timeout=15)
        if resp.status_code == 404:
            logger.warning(f"GitLab project not found: {project_path}")
            return []
        resp.raise_for_status()
        data = resp.json()

    return [
        {
            "sha": c["short_id"],
            "message": c["title"][:80],
            "author": c["author_name"],
            "date": c["authored_date"],
        }
        for c in data
    ]


async def _gitea_commits(
    api_base: str, owner: str, repo: str,
    headers: dict, branch: str, author: Optional[str], since: str,
) -> list[dict]:
    url = f"{api_base}/api/v1/repos/{owner}/{repo}/commits"
    params: dict = {"sha": branch, "limit": 30}
    # Gitea doesn't support since/author filter on all versions, we filter client-side
    headers.setdefault("Accept", "application/json")

    async with httpx.AsyncClient() as client:
        resp = await client.get(url, headers=headers, params=params, timeout=15)
        if resp.status_code == 404:
            # Maybe it's actually a GitLab instance, try that
            logger.info(f"Gitea 404, trying GitLab API for {api_base}/{owner}/{repo}")
            # R2-2: Clear auth headers to avoid leaking Gitea token to GitLab
            gitlab_headers = {}
            return await _gitlab_commits(api_base, owner, repo, gitlab_headers, branch, author, since)
        resp.raise_for_status()
        data = resp.json()

    commits = []
    for c in data:
        commit_info = c.get("commit", c)
        author_info = commit_info.get("author", {})
        commit_author = author_info.get("name", "") or c.get("author", {}).get("login", "")
        commit_date = author_info.get("date", "")
        commit_msg = commit_info.get("message", "").split("\n")[0][:80]
        commit_sha = c.get("sha", "")[:8]

        # Client-side author filter
        if author and author.lower() not in commit_author.lower():
            continue

        commits.append({
            "sha": commit_sha,
            "message": commit_msg,
            "author": commit_author,
            "date": commit_date,
        })

    return commits


async def check_project_git_activity(
    git_repos: list[dict],
    user_mapping: Optional[dict] = None,
    since_hours: int = 48,
) -> dict:
    """
    检查项目所有 Git 仓库的近期活动。

    git_repos: [{"url": "...", "token": "...", "branch": "main", "user_mapping": {...}}]
    user_mapping: {"wecom_userid": "git_username"} (项目级覆盖)

    返回:
    {
        "total_commits": 5,
        "active_authors": ["zhangsan", "lisi"],
        "inactive_members": ["wangwu"],
        "by_author": {"zhangsan": [commit, ...], "lisi": [commit, ...]},
        "repos": [{"url": "...", "commits": 3}, ...]
    }
    """
    all_mapping = dict(user_mapping or {})
    all_commits_by_author: dict[str, list[dict]] = {}
    repo_summaries = []

    for repo_config in git_repos:
        url = repo_config.get("url", "")
        token = repo_config.get("token", "")
        branch = repo_config.get("branch", "main")
        repo_mapping = repo_config.get("user_mapping", {})
        all_mapping.update(repo_mapping)

        commits = await get_recent_commits(
            repo_url=url,
            token=token,
            branch=branch,
            since_hours=since_hours,
        )

        repo_summaries.append({"url": url, "commits": len(commits)})

        for c in commits:
            author = c["author"]
            all_commits_by_author.setdefault(author, []).append(c)

    # Map git authors back to wecom userids
    reverse_mapping = {v.lower(): k for k, v in all_mapping.items()}
    by_member: dict[str, list[dict]] = {}
    for author, commits in all_commits_by_author.items():
        member_id = reverse_mapping.get(author.lower(), author)
        by_member.setdefault(member_id, []).extend(commits)

    return {
        "total_commits": sum(len(c) for c in all_commits_by_author.values()),
        "active_authors": list(all_commits_by_author.keys()),
        "by_member": by_member,
        "repos": repo_summaries,
    }
