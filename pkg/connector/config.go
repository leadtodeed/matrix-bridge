// SPDX-FileCopyrightText: 2026 LeadToDeed Ltd
//
// SPDX-License-Identifier: Apache-2.0

package connector

import (
	_ "embed"
	"errors"
	"fmt"
	"strings"
	"time"

	up "go.mau.fi/util/configupgrade"
	"gopkg.in/yaml.v3"
	"maunium.net/go/mautrix/bridgev2"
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

	Tenant string `yaml:"tenant"`

	// The tenant's numbers whose conversations are bridged, each with what
	// of it is. The first is the default for chats started from Matrix.
	Numbers []NumberConfig `yaml:"numbers"`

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

	// What a message deleted for everyone becomes in Matrix: "mark" (it
	// stays, struck through, as the inbox shows it to the team; the
	// default) or "redact" (it is removed).
	DeletedMessages string `yaml:"deleted_messages"`
	// The largest file bridged either way; 0 is 50 MiB.
	MaxFileBytes int64 `yaml:"max_file_bytes"`

	Metrics MetricsConfig `yaml:"metrics"`
}

func (c *Config) redactDeleted() bool { return c.DeletedMessages == "redact" }

func (c *Config) login(username string) *LoginConfig {
	for i := range c.Logins {
		if c.Logins[i].Username == username {
			return &c.Logins[i]
		}
	}
	return nil
}

// NumberConfig is one WhatsApp number of the tenant (its session id in the
// inbox, like wa-s1) and which of its conversations reach Matrix: all of
// them, or only the listed threads, 1:1 chats with the test numbers, and
// chats started from Matrix.
type NumberConfig struct {
	ID             string   `yaml:"id"`
	All            bool     `yaml:"all"`
	AllowedThreads []int64  `yaml:"allowed_threads"`
	TestNumbers    []string `yaml:"test_numbers"`
}

type MetricsConfig struct {
	// Where to serve Prometheus metrics (/metrics), like 127.0.0.1:8001.
	// Empty serves none.
	Listen string `yaml:"listen"`
}

// ValidateConfig refuses a config the bridge cannot run on, before it
// touches Matrix or the inbox.
func (c *Connector) ValidateConfig() error {
	cfg := &c.Cfg
	var problems []string
	if cfg.Tenant == "" {
		problems = append(problems, "network.tenant is empty")
	}
	if cfg.MessagesURL == "" {
		problems = append(problems, "network.messages_url is empty")
	}
	if len(cfg.Numbers) == 0 {
		problems = append(problems, "network.numbers names no number")
	}
	seen := map[string]bool{}
	for i, n := range cfg.Numbers {
		switch {
		case n.ID == "":
			problems = append(problems, fmt.Sprintf("network.numbers[%d] has no id", i))
		case seen[n.ID]:
			problems = append(problems, fmt.Sprintf("network.numbers names %s twice", n.ID))
		case strings.ContainsAny(n.ID, "/:"):
			problems = append(problems, fmt.Sprintf("network.numbers: %q is not a number's session id", n.ID))
		}
		seen[n.ID] = true
	}
	if cfg.BackfillLimit < 0 || cfg.BackfillLimit > 200 {
		problems = append(problems, fmt.Sprintf("network.backfill_limit is %d; the inbox gives at most 200 messages at once", cfg.BackfillLimit))
	}
	switch cfg.DeletedMessages {
	case "", "mark", "redact":
	default:
		problems = append(problems, fmt.Sprintf("network.deleted_messages is %q; want mark or redact", cfg.DeletedMessages))
	}
	for _, lc := range cfg.Logins {
		if lc.Number != "" && !seen[lc.Number] {
			problems = append(problems, fmt.Sprintf("network.logins: %s starts chats from %s, which network.numbers does not name", lc.Username, lc.Number))
		}
	}
	if len(problems) > 0 {
		return errors.New(strings.Join(problems, "; "))
	}
	return nil
}

var _ bridgev2.ConfigValidatingNetwork = (*Connector)(nil)

func (c *Config) number(id string) *NumberConfig {
	for i := range c.Numbers {
		if c.Numbers[i].ID == id {
			return &c.Numbers[i]
		}
	}
	return nil
}

// defaultNumber is the number a login starts chats from: its own, or the
// first one.
func (c *Config) defaultNumber(username string) string {
	for _, lc := range c.Logins {
		if lc.Username == username && lc.Number != "" {
			return lc.Number
		}
	}
	if len(c.Numbers) == 0 {
		return ""
	}
	return c.Numbers[0].ID
}

func (c *Config) numberIDs() []string {
	out := make([]string, 0, len(c.Numbers))
	for _, n := range c.Numbers {
		out = append(out, n.ID)
	}
	return out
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
	// The number this person starts chats from; empty is the first one.
	Number string `yaml:"number"`
}

func (c *Config) allowed(t *Thread) bool {
	if t == nil {
		return false
	}
	n := c.number(t.NumberID)
	if n == nil {
		return false
	}
	if n.All {
		return true
	}
	for _, id := range n.AllowedThreads {
		if id == t.ID {
			return true
		}
	}
	if t.IsGroup || t.Phone == "" {
		return false
	}
	for _, tn := range n.TestNumbers {
		if strings.TrimPrefix(tn, "+") == strings.TrimPrefix(t.Phone, "+") {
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
	if ua, _ := helper.Get(up.Str, "user_agent"); ua == "l2d-matrix-bridge/0.1" {
		helper.Set(up.Str, "", "user_agent") // 0.x's example: take the versioned default
	}
	helper.Copy(up.Str, "tenant")
	helper.Copy(up.List, "numbers")
	upgradeOneNumber(helper)
	helper.Copy(up.Int, "backfill_limit")
	helper.Copy(up.List, "logins")
	helper.Copy(up.List, "invite_users")
	helper.Copy(up.List, "puppets")
	helper.Copy(up.Map, "sender_names")
	helper.Copy(up.Str, "space_name")
	helper.Copy(up.Str, "deleted_messages")
	helper.Copy(up.Int, "max_file_bytes")
	helper.Copy(up.Str|up.Null, "metrics", "listen")
}

// upgradeOneNumber turns 0.x's one number (number_id, allowed_threads,
// test_numbers) into the numbers list.
func upgradeOneNumber(helper up.Helper) {
	id, ok := helper.Get(up.Str, "number_id")
	if !ok || id == "" || helper.GetNode("numbers") != nil {
		return
	}
	one := NumberConfig{ID: id, AllowedThreads: []int64{}, TestNumbers: []string{}}
	if node := helper.GetNode("allowed_threads"); node != nil && node.Node != nil {
		_ = node.Node.Decode(&one.AllowedThreads)
	}
	if node := helper.GetNode("test_numbers"); node != nil && node.Node != nil {
		_ = node.Node.Decode(&one.TestNumbers)
	}
	var list yaml.Node
	if err := list.Encode([]NumberConfig{one}); err != nil {
		return
	}
	base := helper.GetBaseNode("numbers")
	base.Kind, base.Tag, base.Style, base.Content = list.Kind, list.Tag, list.Style, list.Content
}
