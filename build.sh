#!/bin/sh
# SPDX-FileCopyrightText: 2026 LeadToDeed Ltd
#
# SPDX-License-Identifier: Apache-2.0

# Build the image for the Matrix box (arm64) and load it there over SSH:
#   ./build.sh                       build only
#   ./build.sh ubuntu@HOST KEY       build and `docker load` it on HOST
set -eu
# A failed `docker save` must fail the load too.
set -o pipefail 2>/dev/null || true
cd "$(dirname "$0")"
ARCH=${ARCH:-arm64}
IMAGE=${IMAGE:-localhost/matrix-bridge:latest}

docker build --platform "linux/$ARCH" --build-arg "COMMIT=$(git rev-parse --short HEAD)" -t "$IMAGE" .

if [ $# -ge 1 ]; then
	KEY=${2:?usage: ./build.sh ubuntu@HOST SSH_KEY}
	docker save "$IMAGE" | gzip | ssh -i "$KEY" "$1" 'gunzip | sudo docker load'
fi
