// SPDX-FileCopyrightText: 2026 LeadToDeed Ltd
//
// SPDX-License-Identifier: Apache-2.0

package connector

import (
	_ "embed"
	"strings"
	"time"

	up "go.mau.fi/util/configupgrade"
)

//go:embed example-config.yaml
var exampleConfig string

// Config is the network section of the bridge config. Everything that is a
// shortcut for the demo (which threads, who signs in how) lives here, on the
// Matrix side, rather than in l2d/messages.
type Config struct {
	MessagesURL string `yaml:"messages_url"`
	IdentityURL string `yaml:"identity_url"`
	// The native (PKCE) client the app session was issued to; refreshes
	// must name the same one.
	ClientID  string `yaml:"client_id"`
	UserAgent string `yaml:"user_agent"`

	// A tenant JWT instead of an app session: with a secret, each login
	// signs its own HS256 tokens (aud, sub = its username) and needs no
	// refresh token.
	JWT JWTConfig `yaml:"jwt"`

	Tenant   string `yaml:"tenant"`
	NumberID string `yaml:"number_id"`

	// Only these conversations are bridged, plus any 1:1 chat with one of
	// TestNumbers. Everything else on the number never reaches Matrix.
	AllowedThreads []int64  `yaml:"allowed_threads"`
	TestNumbers    []string `yaml:"test_numbers"`

	BackfillLimit int `yaml:"backfill_limit"`

	// Matrix users with their own app session. The refresh token only seeds
	// the login on first start; the rotated ones are kept in the bridge DB.
	Logins []LoginConfig `yaml:"logins"`
	// Matrix users invited into every portal, who write through the relay
	// (bridge.relay.default_relays) rather than a login of their own.
	InviteUsers []string `yaml:"invite_users"`

	// Inbox usernames shown as a Matrix user of ours: what that person wrote
	// in the inbox or the apps is posted as them (double puppeting), though
	// they have no LeadToDeed session here and send through the relay.
	Puppets []PuppetConfig `yaml:"puppets"`

	// Names for the number's other senders (automations, bots), by inbox
	// username; anybody else is "<name> (l2d)".
	SenderNames map[string]string `yaml:"sender_names"`

	// The name of each login's space of bridged rooms.
	SpaceName string `yaml:"space_name"`
}

type JWTConfig struct {
	// The tenant's shared HS256 secret.
	Secret string `yaml:"secret"`
	// The tenant's audience, {tenant}.<platform domain>.
	Audience string `yaml:"audience"`
	// How long each signed token lives.
	TTL time.Duration `yaml:"ttl"`
}

type PuppetConfig struct {
	MXID     string `yaml:"mxid"`
	Username string `yaml:"username"`
}

func (c *Config) puppet(username string) *PuppetConfig {
	for i := range c.Puppets {
		if c.Puppets[i].Username == username {
			return &c.Puppets[i]
		}
	}
	return nil
}

type LoginConfig struct {
	MXID         string `yaml:"mxid"`
	Username     string `yaml:"username"`
	Email        string `yaml:"email"`
	RefreshToken string `yaml:"refresh_token"`
}

func (c *Config) allowed(t *Thread) bool {
	if t == nil || t.NumberID != c.NumberID {
		return false
	}
	for _, id := range c.AllowedThreads {
		if id == t.ID {
			return true
		}
	}
	if t.IsGroup || t.Phone == "" {
		return false
	}
	for _, n := range c.TestNumbers {
		if strings.TrimPrefix(n, "+") == strings.TrimPrefix(t.Phone, "+") {
			return true
		}
	}
	return false
}

func upgradeConfig(helper up.Helper) {
	helper.Copy(up.Str, "messages_url")
	helper.Copy(up.Str, "identity_url")
	helper.Copy(up.Str, "client_id")
	helper.Copy(up.Str|up.Null, "jwt", "secret")
	helper.Copy(up.Str|up.Null, "jwt", "audience")
	helper.Copy(up.Str|up.Null, "jwt", "ttl")
	helper.Copy(up.Str, "user_agent")
	helper.Copy(up.Str, "tenant")
	helper.Copy(up.Str, "number_id")
	helper.Copy(up.List, "allowed_threads")
	helper.Copy(up.List, "test_numbers")
	helper.Copy(up.Int, "backfill_limit")
	helper.Copy(up.List, "logins")
	helper.Copy(up.List, "invite_users")
	helper.Copy(up.List, "puppets")
	helper.Copy(up.Map, "sender_names")
	helper.Copy(up.Str, "space_name")
}
