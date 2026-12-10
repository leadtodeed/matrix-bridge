// SPDX-FileCopyrightText: 2026 LeadToDeed Ltd
//
// SPDX-License-Identifier: Apache-2.0

package connector

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"time"

	"maunium.net/go/mautrix/bridgev2/status"
)

// --- the login's state, as the homeserver is told it ---------------------------

// setState tells the homeserver the login's state when it changes.
func (c *Client) setState(st status.BridgeStateEvent, code string, err error) {
	c.mu.Lock()
	same := c.state == st
	c.state = st
	c.mu.Unlock()
	if same {
		return
	}
	bs := status.BridgeState{StateEvent: st}
	if err != nil {
		bs.Error, bs.Message = status.BridgeStateErrorCode(code), err.Error()
	}
	c.sendState(bs)
}

// refused is the inbox turning the session down: nothing to wait out, it
// needs a new session (or the right secret) and a restart.
func (c *Client) refused(err error) {
	c.log().Err(err).Msg("LeadToDeed refused the session; it needs a new one")
	c.loggedIn.Store(false)
	sessionUp(c.username, false)
	c.setState(status.StateBadCredentials, "l2d-session", err)
}

// --- the login's metadata ------------------------------------------------------

func (c *Client) meta() *UserLoginMetadata { return c.login.Metadata.(*UserLoginMetadata) }

// updateMeta changes the login's metadata and saves it, one change at a
// time: the feed's cursor and the session's rotated token are both in it.
func (c *Client) updateMeta(ctx context.Context, change func(*UserLoginMetadata)) {
	c.metaMu.Lock()
	defer c.metaMu.Unlock()
	change(c.meta())
	if err := c.saveLogin(ctx); err != nil {
		c.log().Err(err).Msg("Could not save the login's state")
	}
}

func (c *Client) readMeta() UserLoginMetadata {
	c.metaMu.Lock()
	defer c.metaMu.Unlock()
	return *c.meta()
}

func (c *Client) saveCursor(ctx context.Context, cursor string) {
	c.updateMeta(ctx, func(m *UserLoginMetadata) { m.Cursor, m.CursorAt = cursor, time.Now().UnixMilli() })
}

// --- the feed ------------------------------------------------------------------

// follow reads the feed for as long as the login runs. When the feed
// cannot be read on (410: the inbox rebuilt it, or the cursor is too old),
// it starts again from now and reconciles the rooms with the inbox for the
// time it missed.
func (c *Client) follow(ctx context.Context) {
	start := c.readMeta()
	cursor := start.Cursor
	if start.ReconcileFrom != 0 { // asked for before a restart, not done
		c.mu.Lock()
		c.reconcileFrom, c.reconcileGen = time.UnixMilli(start.ReconcileFrom), c.reconcileGen+1
		c.mu.Unlock()
	}
	var b backoff
	failing, resyncs := 0, 0
	// pause waits out a failure; false when the login should stop.
	pause := func(err error, msg string) bool {
		if ctx.Err() != nil {
			return false
		}
		if unauthorized(err) {
			c.refused(err)
			return false
		}
		sessionUp(c.username, false)
		if failing++; failing >= 2 {
			c.setState(status.StateTransientDisconnect, "l2d-unreachable", err)
		}
		wait := b.next(err)
		c.log().Warn().Err(err).Dur("retry_in", wait).Msg(msg)
		return sleep(ctx, wait)
	}
	var snap *Snapshot
	for ctx.Err() == nil {
		if cursor == "" {
			s, err := c.api().Snapshot(ctx, resyncs > 0 || c.reconcilePending())
			if err != nil {
				if !pause(err, "Could not get a feed cursor") {
					return
				}
				continue
			}
			cursor, snap = s.Cursor, s
			c.saveCursor(ctx, cursor)
			c.answered(&b, &failing)
		}
		c.reconcileIfDue(ctx, snap)
		snap = nil
		res, err := c.api().Changes(ctx, cursor, 25)
		if errors.Is(err, ErrResync) {
			if resyncs++; resyncs > 1 && !pause(err, "The feed asks for a resync again") {
				return
			}
			missedFrom := time.UnixMilli(c.readMeta().CursorAt)
			c.log().Warn().Time("missed_from", missedFrom).Msg("The feed cannot be read on from our cursor; starting from now")
			c.markReconcile(ctx, missedFrom, "resync")
			cursor = ""
			continue
		} else if err != nil {
			if !pause(err, "Feed read failed") {
				return
			}
			continue
		}
		c.answered(&b, &failing)
		resyncs = 0
		feedRead(c.username)
		for i := range res.Changes {
			c.handleChange(ctx, &res.Changes[i])
		}
		if res.Cursor != "" && res.Cursor != cursor {
			cursor = res.Cursor
			c.saveCursor(ctx, cursor)
		}
	}
}

// answered is the inbox answering again: whatever failed before is over.
func (c *Client) answered(b *backoff, failing *int) {
	b.reset()
	*failing = 0
	sessionUp(c.username, true)
	c.setState(status.StateConnected, "", nil)
}

// --- reconciling ---------------------------------------------------------------

// markReconcile asks for the rooms to be reconciled with the inbox for
// what happened from a time on (the earliest asked for wins). It is kept
// with the login, so a restart before it is done still does it.
func (c *Client) markReconcile(ctx context.Context, from time.Time, why string) {
	if from.IsZero() || time.Since(from) > 24*time.Hour {
		from = time.Now().Add(-24 * time.Hour)
	}
	// Clocks and the feed's own delay: look a little further back.
	from = from.Add(-time.Minute)
	c.mu.Lock()
	if c.reconcileFrom.IsZero() || from.Before(c.reconcileFrom) {
		c.reconcileFrom = from
	}
	from = c.reconcileFrom
	c.reconcileRooms, c.reconcileNext = nil, time.Time{}
	c.reconcileGen++
	c.mu.Unlock()
	metricResyncs.WithLabelValues(c.username, why).Inc()
	c.updateMeta(ctx, func(m *UserLoginMetadata) { m.ReconcileFrom = from.UnixMilli() })
}

func (c *Client) reconcilePending() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.reconcileFrom.IsZero()
}

// reconcileIfDue runs a reconcile asked for, or retries the rooms one
// left, with backoff.
func (c *Client) reconcileIfDue(ctx context.Context, snap *Snapshot) {
	c.mu.Lock()
	from, rooms, next, gen := c.reconcileFrom, c.reconcileRooms, c.reconcileNext, c.reconcileGen
	c.mu.Unlock()
	if from.IsZero() || time.Now().Before(next) {
		return
	}
	failed, err := c.reconcile(ctx, from, rooms, snap)
	if err != nil {
		c.log().Warn().Err(err).Msg("Could not reconcile; trying again later")
		failed = rooms
	}
	c.mu.Lock()
	if c.reconcileGen != gen {
		c.mu.Unlock()
		return // asked for again meanwhile: that one runs next
	}
	done := err == nil && len(failed) == 0
	if done {
		c.reconcileFrom, c.reconcileRooms = time.Time{}, nil
		c.reconcileBackoff.reset()
	} else {
		c.reconcileRooms = failed
		c.reconcileNext = time.Now().Add(c.reconcileBackoff.next(err))
	}
	c.mu.Unlock()
	if done {
		c.updateMeta(ctx, func(m *UserLoginMetadata) {
			c.mu.Lock()
			defer c.mu.Unlock()
			if c.reconcileGen == gen { // not asked for again since
				m.ReconcileFrom = 0
			}
		})
	}
}

// reconcile brings rooms up to date with their conversations' newest
// messages: what arrived since from is posted, and every message the room
// has is upserted, so an edit, a reaction (added or taken off), a delete
// or a read in the gap is applied; one with nothing new changes nothing.
// With rooms, only those; with snap (the snapshot a fresh cursor came
// with), also the bridged conversations that began in the gap. It answers
// the rooms it could not read, to try again.
func (c *Client) reconcile(ctx context.Context, from time.Time, rooms map[int64]bool, snap *Snapshot) (map[int64]bool, error) {
	tids, err := c.roomThreads(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing rooms: %w", err)
	}
	c.mu.Lock()
	c.threads, c.rosters = map[int64]*Thread{}, map[int64]*Roster{} // may be stale
	c.mu.Unlock()
	limit := min(max(c.cfg().BackfillLimit, 50), 200)
	failed := map[int64]bool{}
	inRoom := map[int64]bool{}
	n := 0
	for _, tid := range tids {
		inRoom[tid] = true
		if rooms != nil && !rooms[tid] {
			continue
		}
		t, _, err := c.thread(ctx, tid)
		if err == nil && c.allowed(ctx, t) {
			var msgs []*Message
			if msgs, _, err = c.api().Messages(ctx, tid, "", limit); err == nil {
				for _, m := range msgs {
					if skip(m) || (arrivedAt(m).Before(from) && !c.known(ctx, msgID(m))) {
						continue // older than the gap and never in the room: not ours to add
					}
					c.queueUpsert(t, m)
					n++
				}
			}
		}
		switch {
		case gone(err):
			c.log().Info().Int64("thread_id", tid).Msg("A room's conversation is no longer readable; not reconciled")
		case err != nil:
			c.log().Warn().Err(err).Int64("thread_id", tid).Msg("Could not reconcile a room")
			failed[tid] = true
		}
	}
	if snap != nil && rooms == nil {
		byThread := map[int64][]*Message{}
		for _, m := range snap.Messages {
			byThread[m.ThreadID] = append(byThread[m.ThreadID], m)
		}
		for _, t := range snap.Threads {
			if inRoom[t.ID] || !c.cfg().allowed(t) {
				continue
			}
			c.remember(t, nil)
			msgs := byThread[t.ID]
			sort.Slice(msgs, func(i, j int) bool { return msgs[i].Sort < msgs[j].Sort })
			for _, m := range msgs {
				if !skip(m) && !arrivedAt(m).Before(from) {
					c.queueUpsert(t, m)
					n++
				}
			}
		}
	}
	c.log().Info().Int("rooms", len(tids)).Int("messages", n).Int("failed", len(failed)).Time("from", from).
		Msg("Reconciled the rooms with the inbox")
	return failed, nil
}

// arrivedAt is when a message reached the inbox: WhatsApp's time, or later
// when a phone was offline.
func arrivedAt(m *Message) time.Time {
	at := time.UnixMilli(m.Ts)
	if m.CreatedAt.After(at) {
		return m.CreatedAt
	}
	return at
}

// gone is a conversation this person may no longer read, or that is no more.
func gone(err error) bool {
	var ae *apiError
	return errors.As(err, &ae) && (ae.Status == http.StatusNotFound || ae.Status == http.StatusForbidden)
}
