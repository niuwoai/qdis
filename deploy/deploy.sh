#!/bin/bash
# 部署 qlite-redis 到线上
# 用法: ./deploy/deploy.sh [目标主机，如 user@host]
set -e

cd "$(dirname "$0")/.."
VERSION=$(grep 'var Version' config/config.go | sed 's/.*"\(.*\)"/\1/')
echo "==> 构建 v${VERSION} (Linux amd64)"
GOOS=linux GOARCH=amd64 go build -o qlite-redis-linux-amd64 ./cmd/qlite-redis

if [ -n "$1" ]; then
  echo "==> 部署到 $1"
  rsync -avz --progress qlite-redis-linux-amd64 "$1:/opt/qlite-redis/qlite-redis"
  echo "==> 重启服务"
  ssh "$1" "sudo systemctl restart qlite-redis"
  echo "==> 完成"
else
  echo "==> 构建完成: qlite-redis-linux-amd64"
  echo "用法: ./deploy/deploy.sh user@your-server"
fi
