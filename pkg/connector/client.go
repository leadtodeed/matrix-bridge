// SPDX-FileCopyrightText: 2026 LeadToDeed Ltd
//
// SPDX-License-Identifier: Apache-2.0

package connector

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/ptr"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/bridgev2/status"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// Client is one Matrix user's LeadToDeed session: it follows the tenant's
// feed and turns the allowed conversations' changes into Matrix events.
type Client struct {
	conn     *Connector
	login    *bridgev2.UserLogin
	sess     *Session
	username string

	mu       sync.Mutex
	threads  map[int64]*Thread
	rosters  map[int64]*Roster
	names    map[networkid.UserID]string
	widPhone map[string]string

	stop context.CancelFunc

	// Seams to the bridge, which LoadUserLogin wires up and tests replace.
	emit      func(bridgev2.RemoteEvent)
	hasRoom   func(context.Context, networkid.PortalKey) bool
	saveLogin func(context.Context) error
	loggedIn  bool
	// A puppet has no session: it only lets its user be posted as.
	puppet bool
}

var (
	_ bridgev2.NetworkAPI                    = (*Client)(nil)
	_ bridgev2.BackfillingNetworkAPI         = (*Client)(nil)
	_ bridgev2.EditHandlingNetworkAPI        = (*Client)(nil)
	_ bridgev2.ReactionHandlingNetworkAPI    = (*Client)(nil)
	_ bridgev2.RedactionHandlingNetworkAPI   = (*Client)(nil)
	_ bridgev2.ReadReceiptHandlingNetworkAPI = (*Client)(nil)
)

func (c *Client) cfg() *Config { return &c.conn.Cfg }

// api is this login's session, or for a puppet the primary login's.
func (c *Client) api() *Session {
	if c.sess != nil {
		return c.sess
	}
	if p := c.conn.primary(); p != nil {
		return p.sess
	}
	return &Session{cfg: c.cfg(), http: nil}
}

// teamSender is how something the number sent, signed by an inbox
// username, is posted: as the login itself, as a puppet's Matrix user, or
// as that sender's ghost.
func (c *Client) teamSender(username, name string) bridgev2.EventSender {
	uid := teamID(username)
	if username == c.username {
		return bridgev2.EventSender{IsFromMe: true, SenderLogin: c.login.ID, Sender: uid}
	}
	if n := c.cfg().SenderNames[username]; n != "" {
		c.name(uid, n)
	} else {
		c.name(uid, firstOf(name, username)+" (l2d)")
	}
	if c.cfg().puppet(username) != nil {
		return bridgev2.EventSender{SenderLogin: loginID(username), Sender: uid}
	}
	return bridgev2.EventSender{Sender: uid}
}

func (c *Client) log() *zerolog.Logger { return &c.login.Log }

// --- ids -------------------------------------------------------------------

func (c *Client) portalKey(threadID int64) networkid.PortalKey {
	return networkid.PortalKey{ID: networkid.PortalID(strconv.FormatInt(threadID, 10))}
}

func threadOf(portal *bridgev2.Portal) (int64, error) {
	return strconv.ParseInt(string(portal.ID), 10, 64)
}

// A message is known by the id its sender gave it when it has one: a send
// from Matrix, or from the apps, is a placeholder first and WhatsApp's id
// after, but its local_id stays.
func msgID(m *Message) networkid.MessageID {
	if m.LocalID != "" {
		return networkid.MessageID("l:" + m.LocalID)
	}
	return networkid.MessageID(m.ID)
}

func phoneID(phone string) networkid.UserID {
	return networkid.UserID("p:" + strings.TrimPrefix(phone, "+"))
}

func teamID(username string) networkid.UserID { return networkid.UserID("t:" + username) }

func (c *Client) myID() networkid.UserID { return teamID(c.username) }

// The number's own phone: what WhatsApp says the number sent with nobody of
// the team behind it.
func (c *Client) numberID() networkid.UserID { return networkid.UserID("n:" + c.cfg().NumberID) }

func (c *Client) widID(wid string) networkid.UserID {
	if p, ok := strings.CutSuffix(wid, "@c.us"); ok {
		return phoneID(p)
	}
	c.mu.Lock()
	phone := c.widPhone[wid]
	c.mu.Unlock()
	if phone != "" {
		return phoneID(phone)
	}
	return networkid.UserID("w:" + wid)
}

func (c *Client) name(uid networkid.UserID, name string) {
	if name == "" {
		return
	}
	c.mu.Lock()
	c.names[uid] = name
	c.mu.Unlock()
}

func (c *Client) senderOf(t *Thread, m *Message) bridgev2.EventSender {
	if m.FromMe {
		if m.SentBy != nil && m.SentBy.Username != "" {
			return c.teamSender(m.SentBy.Username, m.SentBy.Name)
		}
		return bridgev2.EventSender{Sender: c.numberID()}
	}
	if !t.IsGroup {
		return bridgev2.EventSender{Sender: phoneID(t.Phone)}
	}
	if m.Author != nil && m.Author.WID != "" {
		uid := c.widID(m.Author.WID)
		c.name(uid, m.Author.Name)
		return bridgev2.EventSender{Sender: uid}
	}
	return bridgev2.EventSender{Sender: networkid.UserID("w:unknown")}
}

// --- lifecycle ---------------------------------------------------------------

func (c *Client) Connect(ctx context.Context) {
	if c.puppet {
		c.loggedIn = true
		c.login.BridgeState.Send(status.BridgeState{StateEvent: status.StateConnected})
		return
	}
	me, err := c.api().Me(ctx)
	if err != nil {
		c.log().Err(err).Msg("LeadToDeed session does not work")
		c.login.BridgeState.Send(status.BridgeState{StateEvent: status.StateBadCredentials,
			Error: "l2d-session", Message: err.Error()})
		return
	}
	c.loggedIn = true
	c.log().Info().Any("email", me["email"]).Msg("Signed in to LeadToDeed")
	c.login.BridgeState.Send(status.BridgeState{StateEvent: status.StateConnected})

	loopCtx, cancel := context.WithCancel(context.Background())
	loopCtx = c.log().WithContext(loopCtx)
	c.stop = cancel
	c.applyNames(loopCtx)
	go c.resyncAllowed(loopCtx)
	go c.follow(loopCtx)
	go c.keepInvited(loopCtx)
}

func (c *Client) Disconnect() {
	if c.stop != nil {
		c.stop()
	}
}

func (c *Client) IsLoggedIn() bool { return c.loggedIn }

func (c *Client) LogoutRemote(ctx context.Context) {}

func (c *Client) IsThisUser(ctx context.Context, userID networkid.UserID) bool {
	return userID == c.myID()
}

func (c *Client) GetCapabilities(ctx context.Context, portal *bridgev2.Portal) *event.RoomFeatures {
	return &event.RoomFeatures{
		MaxTextLength: 4096,
		Edit:          event.CapLevelFullySupported,
		Delete:        event.CapLevelFullySupported,
		Reaction:      event.CapLevelFullySupported,
		ReactionCount: 1,
		Reply:         event.CapLevelFullySupported,
		ReadReceipts:  true,
	}
}

// applyNames renames what the config names: the senders of sender_names
// (their ghosts may predate the names) and this login's space.
func (c *Client) applyNames(ctx context.Context) {
	for username, name := range c.cfg().SenderNames {
		ghost, err := c.conn.br.GetGhostByID(ctx, teamID(username))
		if err == nil && ghost != nil && ghost.Name != name {
			c.name(teamID(username), name)
			ghost.UpdateInfo(ctx, &bridgev2.UserInfo{Name: ptr.Ptr(name)})
		}
	}
	if name := c.cfg().SpaceName; name != "" {
		room, err := c.login.GetSpaceRoom(ctx)
		if err != nil || room == "" {
			c.log().Warn().Err(err).Msg("No space room to rename")
			return
		}
		_, err = c.conn.br.Bot.SendState(ctx, room, event.StateRoomName, "",
			&event.Content{Parsed: &event.RoomNameEventContent{Name: name}}, time.Time{})
		if err != nil {
			c.log().Warn().Err(err).Msg("Could not rename the space")
		}
	}
}

// resyncAllowed makes a room for every allowed conversation at start, each
// with its newest messages (backfill).
func (c *Client) resyncAllowed(ctx context.Context) {
	for _, tid := range c.cfg().AllowedThreads {
		t, _, err := c.thread(ctx, tid)
		if err != nil || !c.cfg().allowed(t) {
			c.log().Warn().Err(err).Int64("thread_id", tid).Msg("Allowed thread is not readable or not on the number")
			continue
		}
		c.emit(&simplevent.ChatResync{
			EventMeta: simplevent.EventMeta{
				Type:         bridgev2.RemoteEventChatResync,
				PortalKey:    c.portalKey(tid),
				CreatePortal: true,
			},
			GetChatInfoFunc: c.GetChatInfo,
		})
	}
}

// keepInvited invites the relay users into every room of this login.
func (c *Client) keepInvited(ctx context.Context) {
	if len(c.cfg().InviteUsers) == 0 {
		return
	}
	done := map[id.RoomID]bool{}
	for {
		portals, err := c.conn.br.GetAllPortalsWithMXID(ctx)
		if err == nil {
			for _, p := range portals {
				if p.Receiver != "" || done[p.MXID] {
					continue
				}
				ok := true
				for _, u := range c.cfg().InviteUsers {
					if err := c.conn.br.Bot.EnsureInvited(ctx, p.MXID, id.UserID(u)); err != nil {
						ok = false
						c.log().Warn().Err(err).Str("user", u).Stringer("room", p.MXID).Msg("Invite failed")
					}
				}
				done[p.MXID] = ok
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(15 * time.Second):
		}
	}
}

// --- the feed ----------------------------------------------------------------

func (c *Client) follow(ctx context.Context) {
	meta := c.login.Metadata.(*UserLoginMetadata)
	cursor := meta.Cursor
	for ctx.Err() == nil {
		if cursor == "" {
			cur, err := c.api().Cursor(ctx)
			if err != nil {
				c.log().Err(err).Msg("Could not get a feed cursor")
				sleep(ctx, 10*time.Second)
				continue
			}
			cursor = cur
		}
		res, err := c.api().Changes(ctx, cursor, 25)
		if errors.Is(err, ErrResync) {
			c.log().Warn().Msg("Feed asked for a resync; starting from now")
			cursor = ""
			continue
		} else if err != nil {
			if ctx.Err() == nil {
				c.log().Err(err).Msg("Feed read failed")
				sleep(ctx, 5*time.Second)
			}
			continue
		}
		for i := range res.Changes {
			c.handleChange(ctx, &res.Changes[i])
		}
		if res.Cursor != "" && res.Cursor != cursor {
			cursor = res.Cursor
			meta.Cursor = cursor
			if err := c.saveLogin(ctx); err != nil {
				c.log().Err(err).Msg("Could not save the feed cursor")
			}
		}
	}
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

func (c *Client) thread(ctx context.Context, tid int64) (*Thread, *Roster, error) {
	c.mu.Lock()
	t, r := c.threads[tid], c.rosters[tid]
	c.mu.Unlock()
	if t != nil {
		return t, r, nil
	}
	t, r, err := c.api().Thread(ctx, tid)
	if err != nil {
		return nil, nil, err
	}
	c.remember(t, r)
	return t, r, nil
}

func (c *Client) remember(t *Thread, r *Roster) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if t != nil {
		c.threads[t.ID] = t
		if !t.IsGroup && t.Phone != "" {
			c.names[phoneID(t.Phone)] = firstOf(t.ContactName, t.Title, t.WAName, t.Phone)
		}
	}
	if r != nil {
		c.rosters[r.ThreadID] = r
		for _, p := range r.Participants {
			if p.Phone != "" {
				c.widPhone[p.WID] = p.Phone
				c.names[phoneID(p.Phone)] = firstOf(p.ContactName, p.Name, p.Title, p.Phone)
			}
		}
	}
}

func firstOf(s ...string) string {
	for _, x := range s {
		if x != "" {
			return x
		}
	}
	return ""
}

func (c *Client) handleChange(ctx context.Context, ch *Change) {
	switch ch.Kind {
	case "thread":
		if ch.Op != "upsert" {
			return
		}
		var t Thread
		if json.Unmarshal(ch.Data, &t) == nil && t.ID != 0 {
			c.remember(&t, nil)
		}
	case "roster":
		var r Roster
		if ch.Op == "upsert" && json.Unmarshal(ch.Data, &r) == nil && r.ThreadID != 0 {
			c.remember(nil, &r)
		}
	case "message":
		if ch.Op == "delete" {
			c.handleDelete(ctx, ch)
			return
		}
		var m Message
		if json.Unmarshal(ch.Data, &m) != nil || m.ThreadID == 0 || m.NumberID != c.cfg().NumberID {
			return
		}
		t, _, err := c.thread(ctx, m.ThreadID)
		if err != nil || !c.allowed(ctx, t) {
			return
		}
		c.queueUpsert(t, &m)
	}
}

// skip is what never becomes a Matrix message: a placeholder (its real
// message follows under WhatsApp's id, or under the local_id we know), an
// agent's draft that has not gone yet, a share line.
func skip(m *Message) bool {
	return strings.HasPrefix(m.ID, "pending-") || strings.HasPrefix(m.ID, "share-") || m.State == "draft"
}

func (c *Client) handleDelete(ctx context.Context, ch *Change) {
	var key struct {
		NumberID string `json:"number_id"`
		ID       string `json:"id"`
	}
	if json.Unmarshal(ch.Key, &key) != nil || ch.ThreadID == nil || strings.HasPrefix(key.ID, "pending-") {
		return
	}
	t, _, err := c.thread(ctx, *ch.ThreadID)
	if err != nil || !c.allowed(ctx, t) {
		return
	}
	c.emit(&simplevent.MessageRemove{
		EventMeta:     simplevent.EventMeta{Type: bridgev2.RemoteEventMessageRemove, PortalKey: c.portalKey(t.ID)},
		TargetMessage: networkid.MessageID(key.ID),
		OnlyForMe:     true,
	})
}

func (c *Client) queueUpsert(t *Thread, m *Message) {
	if skip(m) {
		return
	}
	c.emit(&simplevent.Message[*Message]{
		EventMeta: simplevent.EventMeta{
			Type:         bridgev2.RemoteEventMessageUpsert,
			PortalKey:    c.portalKey(t.ID),
			CreatePortal: true,
			Sender:       c.senderOf(t, m),
			Timestamp:    time.UnixMilli(m.Ts),
			LogContext: func(z zerolog.Context) zerolog.Context {
				return z.Str("l2d_message_id", m.ID).Int64("thread_id", t.ID)
			},
		},
		Data:               m,
		ID:                 msgID(m),
		ConvertMessageFunc: c.convertMessage,
		HandleExistingFunc: c.handleExisting,
	})
	if len(m.Reactions) > 0 {
		c.emit(c.reactionSync(t, m, msgID(m)))
	}
}

// --- remote -> Matrix ----------------------------------------------------------

var kindLabel = map[string]string{
	"image": "📷 photo", "video": "🎥 video", "audio": "🎤 audio", "ptt": "🎤 voice note",
	"document": "📄 file", "sticker": "sticker", "location": "📍 location", "vcard": "👤 contact",
	"multi_vcard": "👤 contacts", "call_log": "📞 call", "poll_creation": "📊 poll",
}

func content(m *Message) *event.MessageEventContent {
	body, msgType := m.Text, event.MsgText
	switch {
	case m.Kind == "chat" || m.Kind == "":
	case kindLabel[m.Kind] != "":
		label := "[" + kindLabel[m.Kind]
		if m.Media != nil && m.Media.Filename != "" {
			label += ": " + m.Media.Filename
		}
		label += "]"
		if body == "" {
			body = label
		} else {
			body = label + " " + body
		}
	default:
		msgType = event.MsgNotice
		body = firstOf(m.Notice, m.Text, "["+m.Kind+"]")
	}
	if body == "" {
		body = "[empty message]"
	}
	return &event.MessageEventContent{MsgType: msgType, Body: body}
}

func reactionSig(m *Message) string {
	parts := make([]string, 0, len(m.Reactions))
	for _, r := range m.Reactions {
		parts = append(parts, r.Reactor+"="+r.Emoji)
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

func metaOf(m *Message) *MessageMetadata {
	return &MessageMetadata{RemoteID: m.ID, Sort: m.Sort, Text: m.Text, Deleted: m.Deleted != nil,
		Reactions: reactionSig(m), Read: m.State == "read"}
}

func (c *Client) convert(m *Message) *bridgev2.ConvertedMessage {
	cm := &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{
		Type: event.EventMessage, Content: content(m), DBMetadata: metaOf(m),
	}}}
	if m.Reply != nil && m.Reply.To != "" {
		cm.ReplyTo = &networkid.MessageOptionalPartID{MessageID: networkid.MessageID(m.Reply.To)}
	}
	return cm
}

func (c *Client) convertMessage(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, m *Message) (*bridgev2.ConvertedMessage, error) {
	if m.Deleted != nil {
		return nil, bridgev2.ErrIgnoringRemoteEvent
	}
	return c.convert(m), nil
}

// handleExisting turns the feed's "this message, as it is now" into what
// changed since it was bridged: an edit, a delete, its reactions, read.
func (c *Client) handleExisting(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, existing []*database.Message, m *Message) (bridgev2.UpsertResult, error) {
	part := existing[0]
	meta, ok := part.Metadata.(*MessageMetadata)
	if !ok || meta == nil {
		meta = &MessageMetadata{}
		part.Metadata = meta
	}
	t, _, _ := c.thread(ctx, m.ThreadID)
	if t == nil {
		t = &Thread{ID: m.ThreadID}
	}
	key := c.portalKey(m.ThreadID)
	var subs []bridgev2.RemoteEvent
	switch {
	case m.Deleted != nil && !meta.Deleted:
		meta.Deleted = true
		subs = append(subs, &simplevent.MessageRemove{
			EventMeta:     simplevent.EventMeta{Type: bridgev2.RemoteEventMessageRemove, PortalKey: key, Sender: c.senderOf(t, m)},
			TargetMessage: part.ID,
		})
	case m.Deleted == nil && m.Text != meta.Text:
		meta.Text = m.Text
		newContent := content(m)
		subs = append(subs, &simplevent.Message[*Message]{
			EventMeta: simplevent.EventMeta{Type: bridgev2.RemoteEventEdit, PortalKey: key, Sender: c.senderOf(t, m),
				Timestamp: time.Now()},
			Data:          m,
			ID:            part.ID,
			TargetMessage: part.ID,
			ConvertEditFunc: func(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, existing []*database.Message, m *Message) (*bridgev2.ConvertedEdit, error) {
				return &bridgev2.ConvertedEdit{ModifiedParts: []*bridgev2.ConvertedEditPart{{
					Part: existing[0], Type: event.EventMessage, Content: newContent,
				}}}, nil
			},
		})
	}
	if sig := reactionSig(m); sig != meta.Reactions {
		meta.Reactions = sig
		subs = append(subs, c.reactionSync(t, m, part.ID))
	}
	if m.FromMe && !t.IsGroup && m.State == "read" && !meta.Read && t.Phone != "" {
		meta.Read = true
		subs = append(subs, &simplevent.Receipt{
			EventMeta:  simplevent.EventMeta{Type: bridgev2.RemoteEventReadReceipt, PortalKey: key, Sender: bridgev2.EventSender{Sender: phoneID(t.Phone)}},
			LastTarget: part.ID,
		})
	}
	meta.RemoteID, meta.Sort = m.ID, m.Sort
	return bridgev2.UpsertResult{SubEvents: subs, SaveParts: true}, nil
}

func (c *Client) reactorOf(t *Thread, r Reacted) bridgev2.EventSender {
	if r.FromMe {
		if r.SentBy == "" {
			return bridgev2.EventSender{Sender: c.numberID()}
		}
		return c.teamSender(r.SentBy, r.Name)
	}
	if !t.IsGroup && t.Phone != "" {
		return bridgev2.EventSender{Sender: phoneID(t.Phone)}
	}
	uid := c.widID(r.Reactor)
	c.name(uid, r.Name)
	return bridgev2.EventSender{Sender: uid}
}

func (c *Client) reactionSync(t *Thread, m *Message, target networkid.MessageID) bridgev2.RemoteEvent {
	users := map[networkid.UserID]*bridgev2.ReactionSyncUser{}
	for _, r := range m.Reactions {
		s := c.reactorOf(t, r)
		users[s.Sender] = &bridgev2.ReactionSyncUser{
			Reactions: []*bridgev2.BackfillReaction{{
				Sender: s, Emoji: r.Emoji, Timestamp: time.UnixMilli(r.Ts),
			}},
			HasAllReactions: true,
			MaxCount:        1,
		}
	}
	return &simplevent.ReactionSync{
		EventMeta:     simplevent.EventMeta{Type: bridgev2.RemoteEventReactionSync, PortalKey: c.portalKey(t.ID)},
		TargetMessage: target,
		Reactions:     &bridgev2.ReactionSyncData{Users: users, HasAllUsers: true},
	}
}

// --- rooms and people ----------------------------------------------------------

func (c *Client) GetChatInfo(ctx context.Context, portal *bridgev2.Portal) (*bridgev2.ChatInfo, error) {
	if digits, ok := pendingDigits(portal); ok {
		return c.pendingChatInfo(ctx, digits), nil
	}
	tid, err := threadOf(portal)
	if err != nil {
		return nil, err
	}
	t, r, err := c.api().Thread(ctx, tid)
	if err != nil {
		return nil, fmt.Errorf("reading thread %d: %w", tid, err)
	}
	c.remember(t, r)
	members := c.baseMembers()
	info := &bridgev2.ChatInfo{
		Name:        ptr.Ptr(firstOf(t.Title, t.ContactName, t.Phone)),
		Topic:       ptr.Ptr(fmt.Sprintf("LeadToDeed %s · %s · thread %d", c.cfg().Tenant, c.cfg().NumberID, t.ID)),
		CanBackfill: true,
		Members:     &bridgev2.ChatMemberList{IsFull: true},
	}
	if !t.IsGroup && t.Phone != "" {
		other := phoneID(t.Phone)
		info.Type = ptr.Ptr(database.RoomTypeDM)
		info.Members.OtherUserID = other
		members = append(members, bridgev2.ChatMember{EventSender: bridgev2.EventSender{Sender: other}, Membership: event.MembershipJoin})
	} else if r != nil {
		info.Type = ptr.Ptr(database.RoomTypeDefault)
		for _, p := range r.Participants {
			uid := c.widID(p.WID)
			if p.Phone != "" {
				uid = phoneID(p.Phone)
			}
			members = append(members, bridgev2.ChatMember{EventSender: bridgev2.EventSender{Sender: uid}, Membership: event.MembershipJoin})
		}
	}
	info.Members.Members = members
	return info, nil
}

// baseMembers are in every room: the login, and the puppets from the start
// (joined by double puppeting), so their messages in the backfill can be
// posted as them.
func (c *Client) baseMembers() []bridgev2.ChatMember {
	members := []bridgev2.ChatMember{{
		EventSender: bridgev2.EventSender{IsFromMe: true, SenderLogin: c.login.ID, Sender: c.myID()},
		Membership:  event.MembershipJoin,
		PowerLevel:  ptr.Ptr(50),
	}}
	for _, pc := range c.cfg().Puppets {
		members = append(members, bridgev2.ChatMember{
			EventSender: bridgev2.EventSender{SenderLogin: loginID(pc.Username), Sender: teamID(pc.Username)},
			Membership:  event.MembershipJoin,
		})
	}
	return members
}

func (c *Client) GetUserInfo(ctx context.Context, ghost *bridgev2.Ghost) (*bridgev2.UserInfo, error) {
	uid := ghost.ID
	c.mu.Lock()
	name := c.names[uid]
	c.mu.Unlock()
	info := &bridgev2.UserInfo{}
	s := string(uid)
	switch {
	case strings.HasPrefix(s, "p:"):
		info.Identifiers = []string{"tel:+" + s[2:]}
		name = firstOf(name, "+"+s[2:])
	case strings.HasPrefix(s, "t:"):
		name = firstOf(name, s[2:]+" (l2d)")
	case strings.HasPrefix(s, "n:"):
		name = "L2D phone (" + s[2:] + ")"
	default:
		name = firstOf(name, s)
	}
	info.Name = &name
	return info, nil
}

// --- Matrix -> remote ------------------------------------------------------------

func remoteID(msg *database.Message) string {
	if meta, ok := msg.Metadata.(*MessageMetadata); ok && meta != nil && meta.RemoteID != "" {
		return meta.RemoteID
	}
	return string(msg.ID)
}

func (c *Client) HandleMatrixMessage(ctx context.Context, msg *bridgev2.MatrixMessage) (*bridgev2.MatrixMessageResponse, error) {
	switch msg.Content.MsgType {
	case event.MsgText, event.MsgNotice, event.MsgEmote:
	default:
		return nil, fmt.Errorf("only text can be sent to WhatsApp from here for now")
	}
	if digits, ok := pendingDigits(msg.Portal); ok {
		return c.startChat(ctx, msg, digits)
	}
	tid, err := threadOf(msg.Portal)
	if err != nil {
		return nil, err
	}
	localID := localIDFor(msg.Event.ID)
	replyTo := ""
	if msg.ReplyTo != nil {
		replyTo = remoteID(msg.ReplyTo)
	}
	sent, err := c.api().Send(ctx, tid, localID, msg.Content.Body, replyTo)
	if err != nil {
		return nil, err
	}
	meta := &MessageMetadata{Text: msg.Content.Body}
	if sent != nil {
		meta.RemoteID, meta.Sort = sent.ID, sent.Sort
	}
	return &bridgev2.MatrixMessageResponse{DB: &database.Message{
		ID:        networkid.MessageID("l:" + localID),
		SenderID:  c.myID(),
		Timestamp: time.Now(),
		Metadata:  meta,
	}}, nil
}

// localIDFor is the send's local_id: l2d/messages takes up to 64 letters,
// digits and dashes, which a Matrix event id is not. A hash of it, so a
// retried event is still one message.
func localIDFor(evtID id.EventID) string {
	sum := sha256.Sum256([]byte(evtID))
	return "mx-" + hex.EncodeToString(sum[:16])
}

func (c *Client) HandleMatrixEdit(ctx context.Context, msg *bridgev2.MatrixEdit) error {
	tid, err := threadOf(msg.Portal)
	if err != nil {
		return err
	}
	if err = c.api().Edit(ctx, tid, remoteID(msg.EditTarget), msg.Content.Body); err != nil {
		return err
	}
	if meta, ok := msg.EditTarget.Metadata.(*MessageMetadata); ok && meta != nil {
		meta.Text = msg.Content.Body
	}
	return nil
}

func (c *Client) HandleMatrixMessageRemove(ctx context.Context, msg *bridgev2.MatrixMessageRemove) error {
	tid, err := threadOf(msg.Portal)
	if err != nil {
		return err
	}
	return c.api().Delete(ctx, tid, remoteID(msg.TargetMessage))
}

func (c *Client) PreHandleMatrixReaction(ctx context.Context, msg *bridgev2.MatrixReaction) (bridgev2.MatrixReactionPreResponse, error) {
	return bridgev2.MatrixReactionPreResponse{SenderID: c.myID(), Emoji: msg.Content.RelatesTo.Key, MaxReactions: 1}, nil
}

func (c *Client) HandleMatrixReaction(ctx context.Context, msg *bridgev2.MatrixReaction) (*database.Reaction, error) {
	tid, err := threadOf(msg.Portal)
	if err != nil {
		return nil, err
	}
	if err = c.api().React(ctx, tid, remoteID(msg.TargetMessage), msg.PreHandleResp.Emoji); err != nil {
		return nil, err
	}
	return &database.Reaction{}, nil
}

func (c *Client) HandleMatrixReactionRemove(ctx context.Context, msg *bridgev2.MatrixReactionRemove) error {
	tid, err := threadOf(msg.Portal)
	if err != nil {
		return err
	}
	target, err := c.conn.br.DB.Message.GetFirstPartByID(ctx, c.login.ID, msg.TargetReaction.MessageID)
	if err != nil || target == nil {
		return fmt.Errorf("reacted message not found: %v", err)
	}
	return c.api().React(ctx, tid, remoteID(target), "")
}

func (c *Client) HandleMatrixReadReceipt(ctx context.Context, msg *bridgev2.MatrixReadReceipt) error {
	tid, err := threadOf(msg.Portal)
	if err != nil {
		return err
	}
	return c.api().Read(ctx, tid)
}

// --- backfill --------------------------------------------------------------------

func (c *Client) FetchMessages(ctx context.Context, p bridgev2.FetchMessagesParams) (*bridgev2.FetchMessagesResponse, error) {
	if _, ok := pendingDigits(p.Portal); ok {
		return &bridgev2.FetchMessagesResponse{Forward: p.Forward}, nil
	}
	tid, err := threadOf(p.Portal)
	if err != nil {
		return nil, err
	}
	t, _, err := c.thread(ctx, tid)
	if err != nil {
		return nil, err
	}
	limit := p.Count
	if limit <= 0 || limit > c.cfg().BackfillLimit {
		limit = c.cfg().BackfillLimit
	}
	before := string(p.Cursor)
	msgs, hasOlder, err := c.api().Messages(ctx, tid, before, limit)
	if err != nil {
		return nil, err
	}
	out := &bridgev2.FetchMessagesResponse{HasMore: hasOlder, Forward: p.Forward}
	for _, m := range msgs {
		if skip(m) || m.Deleted != nil {
			continue
		}
		bm := &bridgev2.BackfillMessage{
			ConvertedMessage: c.convert(m),
			Sender:           c.senderOf(t, m),
			ID:               msgID(m),
			Timestamp:        time.UnixMilli(m.Ts),
		}
		for _, r := range m.Reactions {
			bm.Reactions = append(bm.Reactions, &bridgev2.BackfillReaction{
				Sender: c.reactorOf(t, r), Emoji: r.Emoji, Timestamp: time.UnixMilli(r.Ts),
			})
		}
		out.Messages = append(out.Messages, bm)
	}
	if len(msgs) > 0 {
		out.Cursor = networkid.PaginationCursor(msgs[0].Sort)
	}
	return out, nil
}
