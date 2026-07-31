#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
REGISTRY="${REGISTRY:-harbor.vibapp.net:30083}"
IMAGE_REPO="${IMAGE_REPO:-tokenhub/qdis}"
PLATFORM="${PLATFORM:-linux/amd64}"
GO_BINARY="${GO_BINARY:-qlite-redis-linux-amd64}"
PUSH="${PUSH:-1}"
PUSH_LATEST="${PUSH_LATEST:-1}"

need_command() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "missing command: $1" >&2
    exit 2
  fi
}

resolve_buildx() {
  if docker buildx version >/dev/null 2>&1; then
    BUILDX=(docker buildx)
    return
  fi
  if command -v docker-buildx >/dev/null 2>&1; then
    BUILDX=("$(command -v docker-buildx)")
    return
  fi
  if [[ -x /opt/homebrew/bin/docker-buildx ]]; then
    BUILDX=(/opt/homebrew/bin/docker-buildx)
    return
  fi
  echo "docker buildx is required" >&2
  exit 2
}

read_version() {
  sed -n 's/.*Version = "\([^"]*\)".*/\1/p' \
    "$ROOT_DIR/config/config.go" | head -n 1
}

inspect_remote_image() {
  "${BUILDX[@]}" imagetools inspect "$1"
}

need_command docker
need_command file
need_command go
resolve_buildx

VERSION="${VERSION:-$(read_version)}"
if [[ -z "$VERSION" ]]; then
  echo "failed to read version from config/config.go" >&2
  exit 3
fi

if [[ "$PLATFORM" != "linux/amd64" ]]; then
  echo "unsupported PLATFORM=$PLATFORM; this release script packages linux/amd64" >&2
  exit 4
fi

IMAGE="${IMAGE:-${REGISTRY}/${IMAGE_REPO}:${VERSION}}"
LATEST_IMAGE="${LATEST_IMAGE:-${REGISTRY}/${IMAGE_REPO}:latest}"

cd "$ROOT_DIR"

echo "==> host cross-compile: $GO_BINARY"
env CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
  go build -mod=vendor -trimpath -ldflags "-s -w" \
  -o "$GO_BINARY" ./cmd/qlite-redis

binary_description="$(file "$GO_BINARY")"
echo "binary: $binary_description"
if ! grep -Eq 'x86-64|x86_64' <<<"$binary_description"; then
  echo "binary architecture mismatch: expected linux/amd64" >&2
  exit 5
fi

docker_args=(
  build
  --platform "$PLATFORM"
  --build-arg "APP_VERSION=$VERSION"
  --build-arg "QLITE_BINARY=$GO_BINARY"
  -t "$IMAGE"
)
if [[ "$PUSH_LATEST" == "1" ]]; then
  docker_args+=(-t "$LATEST_IMAGE")
fi
if [[ "$PUSH" == "1" ]]; then
  docker_args+=(--push)
else
  docker_args+=(--load)
fi
docker_args+=(.)

echo "==> package prebuilt binary"
echo "image: $IMAGE"
if [[ "$PUSH_LATEST" == "1" ]]; then
  echo "latest: $LATEST_IMAGE"
fi
"${BUILDX[@]}" "${docker_args[@]}"

if [[ "$PUSH" == "1" ]]; then
  version_manifest="$(inspect_remote_image "$IMAGE")"
  printf '%s\n' "$version_manifest"
  version_digest="$(sed -n 's/^Digest:[[:space:]]*//p' <<<"$version_manifest" | head -n 1)"
  if [[ -z "$version_digest" ]] ||
    ! grep -Eq "Platform:[[:space:]]+$PLATFORM([[:space:]]|$)" <<<"$version_manifest"; then
    echo "remote manifest verification failed for $IMAGE" >&2
    exit 6
  fi

  if [[ "$PUSH_LATEST" == "1" ]]; then
    latest_manifest="$(inspect_remote_image "$LATEST_IMAGE")"
    printf '%s\n' "$latest_manifest"
    latest_digest="$(sed -n 's/^Digest:[[:space:]]*//p' <<<"$latest_manifest" | head -n 1)"
    if [[ "$version_digest" != "$latest_digest" ]]; then
      echo "remote digest mismatch: version=$version_digest latest=$latest_digest" >&2
      exit 7
    fi
  fi
  echo "verified remote digest: $version_digest ($PLATFORM)"
fi
