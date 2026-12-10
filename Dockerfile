# SPDX-FileCopyrightText: 2026 LeadToDeed Ltd
#
# SPDX-License-Identifier: Apache-2.0

# cgo: mautrix's bridge main links go-sqlite3 even when the database is Postgres.
FROM golang:1.27-alpine AS build
RUN apk add --no-cache gcc musl-dev
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG COMMIT=unknown
RUN CGO_ENABLED=1 go build -tags goolm -trimpath \
	-ldflags "-s -w -X main.Commit=${COMMIT}" -o /matrix-bridge ./cmd/matrix-bridge

FROM alpine:3.22
RUN apk add --no-cache ca-certificates tzdata
COPY --from=build /matrix-bridge /usr/bin/matrix-bridge
WORKDIR /data
ENTRYPOINT ["/usr/bin/matrix-bridge"]
