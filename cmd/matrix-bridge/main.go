// SPDX-FileCopyrightText: 2026 LeadToDeed Ltd
//
// SPDX-License-Identifier: Apache-2.0

// matrix-bridge puts LeadToDeed's WhatsApp inbox (l2d/messages) into Matrix:
// one room per conversation on a number, replies sent as the tenant.
package main

import (
	"maunium.net/go/mautrix/bridgev2/matrix/mxmain"

	"github.com/lead2deed/matrix-bridge/pkg/connector"
)

var (
	Tag       = "unknown"
	Commit    = "unknown"
	BuildTime = "unknown"
)

func main() {
	m := mxmain.BridgeMain{
		Name: "matrix-bridge",
		// The proof of concept's databases belong to this owner; keep it.
		DBOwner:     "megabridge/l2d-bridge",
		Description: "A Matrix bridge for the LeadToDeed WhatsApp inbox",
		URL:         "",
		Version:     "0.1.0",
		Connector:   &connector.Connector{},
	}
	m.InitVersion(Tag, Commit, BuildTime)
	m.Run()
}
