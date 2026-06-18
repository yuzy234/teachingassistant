#!/bin/bash
# ClawWork 一键安装脚本（Ubuntu 22.04+）

set -e

echo "=== ClawWork Install ==="

# 1. 检查 Python 版本
python3 --version || { echo "需要 Python 3.10+"; exit 1; }

# 2. 安装 Python 依赖
pip3 install -r requirements.txt

# 3. 复制配置文件
if [ ! -f .env ]; then
    cp .env.template .env
    echo "请编辑 .env 填入实际配置值，然后重新运行服务。"
fi

# 4. 初始化数据库（自动建表）
python3 -c "from clawwork.database import init_db; init_db(); print('DB initialized')"

# 5. 构建任务看板（如果有 Node.js）
if command -v node &>/dev/null && [ -d taskboard ]; then
    echo "Building taskboard..."
    cd taskboard && npm install && npm run build && cd ..
    echo "Taskboard built at taskboard/dist/"
fi

echo ""
echo "=== 安装完成 ==="
echo "启动服务: python -m clawwork.main"
echo "或使用 Docker: docker-compose up -d"
