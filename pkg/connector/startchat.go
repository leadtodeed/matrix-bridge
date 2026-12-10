// SPDX-FileCopyrightText: 2026 LeadToDeed Ltd
//
// SPDX-License-Identifier: Apache-2.0

package connector

import (
	"context"
	"fmt"
	"strings"
	"time"

	"go.mau.fi/util/ptr"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
)

// Starting a chat from Matrix: `!l2d start-chat +447…` (or `wa-s2:+447…`
// for another number than the login's), or a DM with a contact's ghost
// from Element. Somebody the number already talks to gets their
// conversation's room, with its history. Somebody new gets a room under a
// pending id, "new:<number>:<digits>"; the first message written there
// creates the WhatsApp conversation (l2d/messages has no empty one), and
// the room is moved to its thread (ReIDPortal). Either way the room makes
// the conversation part of the bridge from then on (Client.allowed).

const newPrefix = "new:"

var (
	_ bridgev2.IdentifierResolvingNetworkAPI = (*Client)(nil)
	_ bridgev2.GhostDMCreatingNetworkAPI     = (*Client)(nil)
)

// pendingChat is the number and digits of a room for a chat not started
// yet. 0.x's pending ids had no number: those are the first number's.
func (c *Client) pendingChat(portal *bridgev2.Portal) (number, digits string, ok bool) {
	rest, ok := strings.CutPrefix(string(portal.ID), newPrefix)
	if !ok {
		return "", "", false
	}
	if number, digits, found := strings.Cut(rest, ":"); found {
		return number, digits, true
	}
	return c.cfg().defaultNumber(""), rest, true
}

func digitsOf(s string) string {
	var b strings.Builder
	for _, r := range s {
		if r >= '0' && r <= '9' {
			b.WriteRune(r)
		}
	}
	return b.String()
}

// findChat is the number's one-to-one conversation with these digits, or 0.
func (c *Client) findChat(ctx context.Context, number, digits string) (int64, error) {
	ids, err := c.api().Search(ctx, digits, number)
	if err != nil {
		return 0, fmt.Errorf("searching for %s: %w", digits, err)
	}
	for _, tid := range ids {
		t, _, err := c.thread(ctx, tid)
		if err != nil || t.IsGroup || t.NumberID != number {
			continue
		}
		if digitsOf(firstOf(t.Phone, t.ChatID)) == digits {
			return tid, nil
		}
	}
	return 0, nil
}

func (c *Client) ResolveIdentifier(ctx context.Context, identifier string, createChat bool) (*bridgev2.ResolveIdentifierResponse, error) {
	number := c.cfg().defaultNumber(c.username)
	if n, phone, ok := strings.Cut(identifier, ":"); ok {
		if c.cfg().number(n) == nil {
			return nil, fmt.Errorf("%s is not a bridged number (%s)", n, strings.Join(c.cfg().numberIDs(), ", "))
		}
		number, identifier = n, phone
	}
	e164, err := bridgev2.CleanPhoneNumber(identifier)
	if err != nil {
		return nil, fmt.Errorf("a phone number with its country code, like +447700900123: %w", err)
	}
	return c.resolve(ctx, number, digitsOf(e164), createChat)
}

func (c *Client) CreateChatWithGhost(ctx context.Context, ghost *bridgev2.Ghost) (*bridgev2.CreateChatResponse, error) {
	digits, ok := strings.CutPrefix(string(ghost.ID), "p:")
	if !ok {
		return nil, fmt.Errorf("only somebody with a phone number can be messaged from here")
	}
	resp, err := c.resolve(ctx, c.cfg().defaultNumber(c.username), digits, true)
	if err != nil {
		return nil, err
	}
	return resp.Chat, nil
}

func (c *Client) resolve(ctx context.Context, number, digits string, createChat bool) (*bridgev2.ResolveIdentifierResponse, error) {
	uid := phoneID(digits)
	ghost, err := c.conn.br.GetGhostByID(ctx, uid)
	if err != nil {
		return nil, err
	}
	info, _ := c.GetUserInfo(ctx, ghost)
	resp := &bridgev2.ResolveIdentifierResponse{Ghost: ghost, UserID: uid, UserInfo: info}
	if !createChat {
		return resp, nil
	}
	tid, err := c.findChat(ctx, number, digits)
	if err != nil {
		return nil, err
	}
	key := networkid.PortalKey{ID: networkid.PortalID(newPrefix + number + ":" + digits)}
	if tid != 0 {
		key = c.portalKey(tid)
	}
	portal, err := c.conn.br.GetPortalByKey(ctx, key)
	if err != nil {
		return nil, err
	}
	chatInfo, err := c.GetChatInfo(ctx, portal)
	if err != nil {
		return nil, err
	}
	c.log().Info().Str("number", number).Str("digits", digits).Int64("thread_id", tid).Msg("Starting a chat from Matrix")
	resp.Chat = &bridgev2.CreateChatResponse{PortalKey: key, Portal: portal, PortalInfo: chatInfo}
	return resp, nil
}

// pendingChatInfo is a DM with somebody the number has not talked to yet.
func (c *Client) pendingChatInfo(ctx context.Context, number, digits string) *bridgev2.ChatInfo {
	other := phoneID(digits)
	c.mu.Lock()
	name := firstOf(c.names[other], "+"+digits)
	c.mu.Unlock()
	members := c.baseMembers()
	members = append(members, bridgev2.ChatMember{EventSender: bridgev2.EventSender{Sender: other}, Membership: event.MembershipJoin})
	return &bridgev2.ChatInfo{
		Name:    ptr.Ptr(name),
		Topic:   ptr.Ptr(fmt.Sprintf("LeadToDeed %s · %s · new chat: your first message starts it", c.cfg().Tenant, number)),
		Type:    ptr.Ptr(database.RoomTypeDM),
		Members: &bridgev2.ChatMemberList{IsFull: true, OtherUserID: other, Members: members},
	}
}

// startChat sends the first message of a pending room, which makes the
// WhatsApp conversation, and moves the room onto it.
func (c *Client) startChat(ctx context.Context, msg *bridgev2.MatrixMessage, number, digits string) (*bridgev2.MatrixMessageResponse, error) {
	localID := localIDFor(msg.Event.ID)
	t, sent, err := c.api().StartChat(ctx, number, "+"+digits, localID, msg.Content.Body)
	if err != nil {
		return nil, err
	}
	c.remember(t, nil)
	res, _, err := c.conn.br.ReIDPortal(ctx, msg.Portal.PortalKey, c.portalKey(t.ID))
	if err != nil {
		c.log().Err(err).Int64("thread_id", t.ID).Msg("Could not move the new chat's room onto its conversation")
	} else {
		c.log().Info().Int64("thread_id", t.ID).Stringer("result", res).Msg("New chat started from Matrix")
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

// allowed is whether a conversation is bridged: the config's, a test
// number's, or one that already has a room (started from Matrix).
func (c *Client) allowed(ctx context.Context, t *Thread) bool {
	if c.cfg().allowed(t) {
		return true
	}
	if t == nil || c.cfg().number(t.NumberID) == nil {
		return false
	}
	return c.hasRoom(ctx, c.portalKey(t.ID))
}
