#!/bin/sh
# SPDX-FileCopyrightText: 2026 LeadToDeed Ltd
#
# SPDX-License-Identifier: Apache-2.0

# Build the image for one platform and, optionally, load it on a host over SSH:
#   ./build.sh                          build for this machine's platform
#   ARCH=arm64 ./build.sh ubuntu@HOST KEY   build and `docker load` it on HOST
# Release images (amd64 + arm64, signed) come from CI, not from here.
set -eu
set -o pipefail 2>/dev/null || true
cd "$(dirname "$0")"
ARCH=${ARCH:-$(docker version -f '{{.Server.Arch}}')}
IMAGE=${IMAGE:-localhost/matrix-bridge:latest}

docker buildx build --platform "linux/$ARCH" --load \
	--build-arg "COMMIT=$(git rev-parse HEAD)" \
	--build-arg "TAG=$(git describe --exact-match --tags 2>/dev/null || true)" \
	-t "$IMAGE" .

if [ $# -ge 1 ]; then
	KEY=${2:?usage: ./build.sh ubuntu@HOST SSH_KEY}
	docker save "$IMAGE" | gzip | ssh -i "$KEY" "$1" 'gunzip | sudo docker load'
fi
