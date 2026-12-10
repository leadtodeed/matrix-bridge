# SPDX-FileCopyrightText: 2026 LeadToDeed Ltd
#
# SPDX-License-Identifier: Apache-2.0

# No cgo, so one builder cross-compiles every platform:
#   docker buildx build --platform linux/amd64,linux/arm64 .
FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG TARGETOS TARGETARCH
ARG TAG=unknown
ARG COMMIT=unknown
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -tags goolm -trimpath \
	-ldflags "-s -w -X main.Tag=${TAG} -X main.Commit=${COMMIT} -X main.BuildTime=$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
	-o /matrix-bridge ./cmd/matrix-bridge

FROM alpine:3.22
RUN apk add --no-cache ca-certificates tzdata
COPY --from=build /matrix-bridge /usr/bin/matrix-bridge
# Unprivileged by default; deployments may pass their own --user.
USER 65534:65534
WORKDIR /data
ENTRYPOINT ["/usr/bin/matrix-bridge"]
