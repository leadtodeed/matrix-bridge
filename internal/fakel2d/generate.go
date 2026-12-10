// SPDX-FileCopyrightText: 2026 LeadToDeed Ltd
//
// SPDX-License-Identifier: Apache-2.0

package fakel2d

// l2d-openapi.json is L2D's published contract, as served at
// https://{tenant}.leadtodeed.ai/messages/api/v1/openapi.json. To take a new
// version: replace the file, then `go generate ./internal/fakel2d`.
//
//go:generate go tool oapi-codegen -config oapi-codegen.yaml l2d-openapi.json
