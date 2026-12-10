// SPDX-FileCopyrightText: 2026 LeadToDeed Ltd
//
// SPDX-License-Identifier: Apache-2.0

package connector

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"go.mau.fi/util/configupgrade"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

type Connector struct {
	br  *bridgev2.Bridge
	Cfg Config
	// The bridge's version, for its User-Agent and the session's device.
	Version string
}

var _ bridgev2.NetworkConnector = (*Connector)(nil)

func (c *Connector) Init(br *bridgev2.Bridge) { c.br = br }

// Start makes the logins the config names, once. There is no login flow in
// Matrix: a login either signs tenant tokens (network.jwt.secret), or holds
// a LeadToDeed app session whose first refresh token is in the config and
// every rotation after it in the bridge's own database.
func (c *Connector) Start(ctx context.Context) error {
	if c.Cfg.Metrics.Listen != "" {
		if err := serveMetrics(c.Cfg.Metrics.Listen, c.br.Log); err != nil {
			return err
		}
		c.br.Log.Info().Str("listen", c.Cfg.Metrics.Listen).Msg("Serving metrics")
	}
	if err := c.numberMessageIDs(ctx); err != nil {
		return err
	}
	for _, lc := range c.Cfg.Logins {
		if lc.RefreshToken == "" && c.Cfg.JWT.Secret == "" {
			continue
		}
		user, err := c.br.GetUserByMXID(ctx, id.UserID(lc.MXID))
		if err != nil {
			return fmt.Errorf("user %s: %w", lc.MXID, err)
		}
		if len(user.GetUserLogins()) > 0 {
			continue
		}
		_, err = user.NewLogin(ctx, &database.UserLogin{
			ID:         loginID(lc.Username),
			RemoteName: fmt.Sprintf("%s (%s, %s)", lc.Email, c.Cfg.Tenant, strings.Join(c.Cfg.numberIDs(), ", ")),
			Metadata:   &UserLoginMetadata{Username: lc.Username, RefreshToken: lc.RefreshToken},
		}, nil)
		if err != nil {
			return fmt.Errorf("login for %s: %w", lc.MXID, err)
		}
		c.br.Log.Info().Str("mxid", lc.MXID).Msg("Created the configured login")
	}
	// A puppet is a login with no session: it exists so what that person
	// wrote in the inbox can be posted as their Matrix user.
	for _, pc := range c.Cfg.Puppets {
		user, err := c.br.GetUserByMXID(ctx, id.UserID(pc.MXID))
		if err != nil {
			return fmt.Errorf("user %s: %w", pc.MXID, err)
		}
		if len(user.GetUserLogins()) > 0 {
			continue
		}
		_, err = user.NewLogin(ctx, &database.UserLogin{
			ID:         loginID(pc.Username),
			RemoteName: pc.Username + " (puppet)",
			Metadata:   &UserLoginMetadata{Username: pc.Username, Puppet: true},
		}, nil)
		if err != nil {
			return fmt.Errorf("puppet login for %s: %w", pc.MXID, err)
		}
	}
	return c.dropPerLoginPortals(ctx)
}

// dropPerLoginPortals removes the rooms of the first version, whose portals
// belonged to one login; they are shared now, and made again at start.
func (c *Connector) dropPerLoginPortals(ctx context.Context) error {
	portals, err := c.br.GetAllPortalsWithMXID(ctx)
	if err != nil {
		return err
	}
	for _, p := range portals {
		if p.Receiver == "" {
			continue
		}
		if err = c.br.Bot.DeleteRoom(ctx, p.MXID, false); err != nil {
			c.br.Log.Warn().Err(err).Stringer("room", p.MXID).Msg("Could not clean up an old room")
		}
		if err = p.Delete(ctx); err != nil {
			return fmt.Errorf("deleting old portal %s: %w", p.ID, err)
		}
		c.br.Log.Info().Str("portal_id", string(p.ID)).Msg("Dropped a per-login portal")
	}
	return nil
}

// numberMessageIDs puts the number into the ids of messages bridged by
// 0.x, which bridged one number and keyed WhatsApp's ids bare: they are
// that number's, the first in the config. Once, in one transaction;
// reactions follow their message (ON UPDATE CASCADE).
func (c *Connector) numberMessageIDs(ctx context.Context) error {
	const done = database.Key("l2d_message_ids_numbered")
	if c.br.DB.KV.Get(ctx, done) != "" || len(c.Cfg.Numbers) == 0 {
		return nil
	}
	number := c.Cfg.Numbers[0].ID
	err := c.br.DB.DoTxn(ctx, nil, func(ctx context.Context) error {
		for _, tc := range [][2]string{{"message", "id"}, {"message", "reply_to_id"}, {"message", "thread_root_id"},
			{"backfill_task", "oldest_message_id"}} {
			res, err := c.br.DB.Exec(ctx, fmt.Sprintf(`UPDATE %[1]s SET %[2]s = $2 || '/' || %[2]s
				WHERE bridge_id = $1 AND %[2]s IS NOT NULL AND %[2]s <> '' AND %[2]s NOT LIKE 'l:%%' AND strpos(%[2]s, '/') = 0`, tc[0], tc[1]),
				c.br.ID, number)
			if err != nil {
				return fmt.Errorf("numbering %s.%s: %w", tc[0], tc[1], err)
			}
			if n, _ := res.RowsAffected(); n > 0 {
				c.br.Log.Info().Str("column", tc[0]+"."+tc[1]).Int64("rows", n).Str("number", number).Msg("Put the number into 0.x message ids")
			}
		}
		return c.br.DB.KV.SetWithError(ctx, done, number)
	})
	return err
}

// primary is the login with a session, the one puppets send through.
func (c *Connector) primary() *Client {
	for _, lc := range c.Cfg.Logins {
		if ul := c.br.GetCachedUserLoginByID(loginID(lc.Username)); ul != nil {
			if cl, ok := ul.Client.(*Client); ok && !cl.puppet {
				return cl
			}
		}
	}
	return nil
}

func loginID(username string) networkid.UserLoginID {
	return networkid.UserLoginID("l2d:" + username)
}

func (c *Connector) GetName() bridgev2.BridgeName {
	return bridgev2.BridgeName{
		DisplayName:      "LeadToDeed",
		NetworkURL:       c.Cfg.MessagesURL,
		NetworkID:        "l2d",
		BeeperBridgeType: "l2d-bridge",
		DefaultPort:      29340,
	}
}

func (c *Connector) GetBridgeInfoVersion() (info, capabilities int) { return 1, 2 }

func (c *Connector) GetCapabilities() *bridgev2.NetworkGeneralCapabilities {
	return &bridgev2.NetworkGeneralCapabilities{}
}

func (c *Connector) GetConfig() (string, any, configupgrade.Upgrader) {
	return exampleConfig, &c.Cfg, configupgrade.SimpleUpgrader(upgradeConfig)
}

type UserLoginMetadata struct {
	Username     string `json:"username"`
	Puppet       bool   `json:"puppet,omitempty"`
	RefreshToken string `json:"refresh_token"`
	Cursor       string `json:"cursor"`
	// When the cursor was last moved on (Unix ms): what a 410 missed is
	// from here.
	CursorAt int64 `json:"cursor_at,omitempty"`
	// A reconcile asked for and not done yet, from then (Unix ms).
	ReconcileFrom int64 `json:"reconcile_from,omitempty"`
}

// MessageMetadata is what a message said when it was last bridged, so an
// upsert of the same message from the feed can be turned into what changed.
type MessageMetadata struct {
	RemoteID  string `json:"remote_id"`
	Sort      string `json:"sort,omitempty"`
	Text      string `json:"text"`
	Deleted   bool   `json:"deleted,omitempty"`
	Reactions string `json:"reactions,omitempty"`
	Read      bool   `json:"read,omitempty"`
	// The feed's place of the last change applied: an older one is not.
	Seq int64 `json:"seq,omitempty"`
	// The file could not be bridged and will not be (too large, gone).
	MediaFailed bool `json:"media_failed,omitempty"`
	// The file in Matrix, once it is there.
	MediaURL  id.ContentURIString      `json:"media_url,omitempty"`
	MediaFile *event.EncryptedFileInfo `json:"media_file,omitempty"`
}

func (c *Connector) GetDBMetaTypes() database.MetaTypes {
	return database.MetaTypes{
		Message:   func() any { return &MessageMetadata{} },
		UserLogin: func() any { return &UserLoginMetadata{} },
	}
}

func (c *Connector) LoadUserLogin(ctx context.Context, login *bridgev2.UserLogin) error {
	meta := login.Metadata.(*UserLoginMetadata)
	cl := &Client{
		conn:     c,
		login:    login,
		username: meta.Username,
		puppet:   meta.Puppet,
		threads:  map[int64]*Thread{},
		rosters:  map[int64]*Roster{},
		names:    map[networkid.UserID]string{},
		widPhone: map[string]string{},
	}
	cl.emit = func(evt bridgev2.RemoteEvent) { c.br.QueueRemoteEvent(login, evt) }
	cl.hasRoom = func(ctx context.Context, key networkid.PortalKey) bool {
		p, err := c.br.GetExistingPortalByKey(ctx, key)
		return err == nil && p != nil && p.MXID != ""
	}
	cl.saveLogin = login.Save
	cl.sendState = func(bs status.BridgeState) { login.BridgeState.Send(bs) }
	cl.roomThreads = func(ctx context.Context) ([]int64, error) {
		portals, err := c.br.GetAllPortalsWithMXID(ctx)
		if err != nil {
			return nil, err
		}
		var out []int64
		for _, p := range portals {
			if tid, err := threadOf(p); err == nil && p.Receiver == "" {
				out = append(out, tid)
			}
		}
		return out, nil
	}
	cl.download = func(ctx context.Context, uri id.ContentURIString, file *event.EncryptedFileInfo) ([]byte, error) {
		return c.br.Bot.DownloadMedia(ctx, uri, file)
	}
	cl.known = func(ctx context.Context, id networkid.MessageID) bool {
		m, err := c.br.DB.Message.GetFirstPartByID(ctx, login.ID, id)
		return err == nil && m != nil
	}
	if meta.Puppet {
		login.Client = cl
		return nil
	}
	email := ""
	for _, lc := range c.Cfg.Logins {
		if lc.Username == meta.Username {
			email = lc.Email
		}
	}
	cl.sess = &Session{
		cfg:          &c.Cfg,
		version:      c.Version,
		http:         &http.Client{Timeout: 60 * time.Second},
		bulk:         &http.Client{Timeout: 15 * time.Minute},
		username:     meta.Username,
		email:        email,
		refreshToken: meta.RefreshToken,
		save: func(ctx context.Context, token string) error {
			cl.metaMu.Lock()
			defer cl.metaMu.Unlock()
			meta.RefreshToken = token
			return login.Save(ctx)
		},
	}
	login.Client = cl
	return nil
}

// No login flow: logins come from the config (see Start).
func (c *Connector) GetLoginFlows() []bridgev2.LoginFlow {
	return []bridgev2.LoginFlow{{
		Name:        "Configured",
		Description: "Logins are set up in the bridge config by the administrator",
		ID:          "configured",
	}}
}

func (c *Connector) CreateLogin(ctx context.Context, user *bridgev2.User, flowID string) (bridgev2.LoginProcess, error) {
	return nil, fmt.Errorf("logins are set up in the bridge config (network.logins), not from Matrix")
}
