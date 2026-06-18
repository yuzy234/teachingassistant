#!/bin/bash
# 批量同步 template 到各 family 实例
# 同步内容：SOUL.md、skills/、knowledge/
# 不会覆盖：MEMORY.md、memory/（家庭私有数据）
#
# 用法：
#   bash sync_template.sh              # 同步全部
#   bash sync_template.sh skills       # 只同步 skills
#   bash sync_template.sh soul         # 只同步 SOUL.md
#   bash sync_template.sh knowledge    # 只同步 knowledge
#   bash sync_template.sh --dry-run    # 只看不做

set -euo pipefail

FAMILIES_DIR="${HOME}/.openclaw-clawwork"
TEMPLATE_DIR="${FAMILIES_DIR}/template/workspace"

DRY_RUN=false
SYNC_SOUL=true
SYNC_SKILLS=true
SYNC_KNOWLEDGE=true

for arg in "$@"; do
    case "$arg" in
        --dry-run)  DRY_RUN=true ;;
        soul)       SYNC_SKILLS=false; SYNC_KNOWLEDGE=false ;;
        skills)     SYNC_SOUL=false; SYNC_KNOWLEDGE=false ;;
        knowledge)  SYNC_SOUL=false; SYNC_SKILLS=false ;;
    esac
done

echo "=== Template Sync ==="
echo "Source: ${TEMPLATE_DIR}"
$DRY_RUN && echo "** DRY RUN — no changes will be made **"
echo ""

count=0
for family_dir in "$FAMILIES_DIR"/family-*/; do
    [ -d "$family_dir" ] || continue
    fam=$(basename "$family_dir")
    ws="${family_dir}workspace"
    [ -d "$ws" ] || continue

    changes=""

    # SOUL.md
    if $SYNC_SOUL && [ -f "$TEMPLATE_DIR/SOUL.md" ]; then
        if ! diff -q "$TEMPLATE_DIR/SOUL.md" "$ws/SOUL.md" &>/dev/null; then
            changes="${changes} SOUL.md"
            if ! $DRY_RUN; then
                cp "$TEMPLATE_DIR/SOUL.md" "$ws/SOUL.md"
            fi
        fi
    fi

    # skills/
    if $SYNC_SKILLS && [ -d "$TEMPLATE_DIR/skills" ]; then
        if ! diff -rq "$TEMPLATE_DIR/skills" "$ws/skills" &>/dev/null 2>&1; then
            changes="${changes} skills/"
            if ! $DRY_RUN; then
                rm -rf "$ws/skills"
                cp -r "$TEMPLATE_DIR/skills" "$ws/skills"
            fi
        fi
    fi

    # knowledge/
    if $SYNC_KNOWLEDGE && [ -d "$TEMPLATE_DIR/knowledge" ]; then
        if ! diff -rq "$TEMPLATE_DIR/knowledge" "$ws/knowledge" &>/dev/null 2>&1; then
            changes="${changes} knowledge/"
            if ! $DRY_RUN; then
                rm -rf "$ws/knowledge"
                cp -r "$TEMPLATE_DIR/knowledge" "$ws/knowledge"
            fi
        fi
    fi

    if [ -n "$changes" ]; then
        echo "$fam: updated${changes}"
        # Clear sessions so LLM picks up new content
        if ! $DRY_RUN; then
            rm -rf "${family_dir}.openclaw/agents/main/sessions" "${family_dir}.openclaw/agents/followup/sessions"
            mkdir -p "${family_dir}.openclaw/agents/main/sessions" "${family_dir}.openclaw/agents/followup/sessions"
            printf "{}\n" > "${family_dir}.openclaw/agents/main/sessions/sessions.json"
            printf "{}\n" > "${family_dir}.openclaw/agents/followup/sessions/sessions.json"
        fi
        count=$((count + 1))
    else
        echo "$fam: up to date"
    fi
done

echo ""
echo "Updated: ${count} instance(s)"

# Restart all running services
if [ "$count" -gt 0 ] && ! $DRY_RUN; then
    echo ""
    echo "Restarting services..."
    for svc in $(systemctl --user list-units 'openclaw-family-*' --no-legend --state=running 2>/dev/null | awk '{print $1}'); do
        systemctl --user restart "$svc"
        echo "  $svc restarted"
    done
    echo "Done."
fi
