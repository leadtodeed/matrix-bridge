// SPDX-FileCopyrightText: 2026 LeadToDeed Ltd
//
// SPDX-License-Identifier: Apache-2.0

package connector

import (
	"context"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"

	"github.com/lead2deed/matrix-bridge/internal/fakel2d"
)

const (
	tenant   = "acme"
	numberID = "wa-s1"
	secret   = "s3cret"
	contact  = "+447700900001"
	stranger = "+447700900999"
)

type harness struct {
	t      *testing.T
	fake   *fakel2d.Fake
	client *Client
	events chan bridgev2.RemoteEvent
	direct *fakel2d.Thread // allowed 1:1
	other  *fakel2d.Thread // not allowed
}

// newHarness is one login ("alice") of a bridge on a fake L2D, signing in
// with the tenant JWT; remote events land in h.events instead of a bridge.
func newHarness(t *testing.T, tweak func(*Config)) *harness {
	t.Helper()
	fake := fakel2d.New(tenant, numberID, "+447700900000")
	fake.Secret = secret
	fake.AutoDeliver = true
	srv := fake.Start()
	t.Cleanup(func() {
		srv.Close()
		for _, e := range fake.ContractErrors {
			t.Errorf("contract: %s", e)
		}
	})
	h := &harness{t: t, fake: fake, events: make(chan bridgev2.RemoteEvent, 64)}
	h.direct = fake.AddThread(fakel2d.Thread{Phone: contact, ChatId: "447700900001@c.us", ContactName: "Bob Contact"})
	h.other = fake.AddThread(fakel2d.Thread{Phone: stranger, ChatId: "447700900999@c.us", ContactName: "Stranger"})

	cfg := Config{
		MessagesURL: srv.URL, UserAgent: "matrix-bridge-test", Tenant: tenant, NumberID: numberID,
		JWT:            JWTConfig{Secret: secret, Audience: tenant + ".leadtodeed.ai", TTL: time.Hour},
		AllowedThreads: []int64{h.direct.Id}, BackfillLimit: 50,
		Logins: []LoginConfig{{MXID: "@alice:example.com", Username: "alice", Email: "alice@example.com"}},
	}
	if tweak != nil {
		tweak(&cfg)
	}
	conn := &Connector{Cfg: cfg}
	login := &bridgev2.UserLogin{
		UserLogin: &database.UserLogin{ID: loginID("alice"), Metadata: &UserLoginMetadata{Username: "alice"}},
		Log:       zerolog.Nop(),
	}
	if err := conn.LoadUserLogin(context.Background(), login); err != nil {
		t.Fatal(err)
	}
	h.client = login.Client.(*Client)
	h.client.emit = func(evt bridgev2.RemoteEvent) { h.events <- evt }
	h.client.hasRoom = func(context.Context, networkid.PortalKey) bool { return false }
	h.client.saveLogin = func(context.Context) error { return nil }
	return h
}

// follow runs the feed loop until the test ends.
func (h *harness) follow() {
	ctx, cancel := context.WithCancel(context.Background())
	h.t.Cleanup(cancel)
	go h.client.follow(ctx)
}

// next is the next upsert of a message, skipping other events.
func (h *harness) next() *simplevent.Message[*Message] {
	h.t.Helper()
	timeout := time.After(5 * time.Second)
	for {
		select {
		case evt := <-h.events:
			if m, ok := evt.(*simplevent.Message[*Message]); ok && m.Type == bridgev2.RemoteEventMessageUpsert {
				return m
			}
		case <-timeout:
			h.t.Fatal("no message event")
			return nil
		}
	}
}

// quiet asserts no message upsert arrives for a moment.
func (h *harness) quiet() {
	h.t.Helper()
	timeout := time.After(300 * time.Millisecond)
	for {
		select {
		case evt := <-h.events:
			if m, ok := evt.(*simplevent.Message[*Message]); ok && m.Type == bridgev2.RemoteEventMessageUpsert {
				h.t.Fatalf("unexpected message event %s", m.ID)
			}
		case <-timeout:
			return
		}
	}
}

func TestSessionAgainstFake(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	s := h.client.api()

	me, err := s.Me(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if tenants, _ := me["tenants"].([]any); len(tenants) != 1 || tenants[0].(map[string]any)["username"] != "alice" {
		t.Fatalf("me: %v", me)
	}
	if _, err = s.Cursor(ctx); err != nil {
		t.Fatal(err)
	}
	thread, _, err := s.Thread(ctx, h.direct.Id)
	if err != nil || thread.Phone != contact {
		t.Fatalf("thread: %v %v", thread, err)
	}
	h.fake.AllowContract(`Error at "/local_id"`) // the next send is wrong on purpose
	if _, err = s.Send(ctx, h.direct.Id, "$not:a-local-id", "x", ""); err == nil || !strings.Contains(err.Error(), "400") {
		t.Fatalf("an invalid local_id must be refused, got %v", err)
	}
	sent, err := s.Send(ctx, h.direct.Id, localIDFor("$event:example.com"), "hello", "")
	if err != nil || !strings.HasPrefix(sent.ID, "pending-") {
		t.Fatalf("send: %+v %v", sent, err)
	}
	msgs, _, err := s.Messages(ctx, h.direct.Id, "", 50)
	if err != nil || len(msgs) != 1 || msgs[0].Text != "hello" || msgs[0].LocalID != localIDFor("$event:example.com") {
		t.Fatalf("messages after delivery: %+v %v", msgs, err)
	}
	real := msgs[0].ID
	for _, step := range []func() error{
		func() error { return s.Edit(ctx, h.direct.Id, real, "hello again") },
		func() error { return s.React(ctx, h.direct.Id, real, "👍") },
		func() error { return s.Read(ctx, h.direct.Id) },
		func() error { return s.Delete(ctx, h.direct.Id, real) },
	} {
		if err = step(); err != nil {
			t.Fatal(err)
		}
	}
	ids, err := s.Search(ctx, "447700900001", numberID)
	if err != nil || len(ids) != 1 || ids[0] != h.direct.Id {
		t.Fatalf("search: %v %v", ids, err)
	}
	nt, nm, err := s.StartChat(ctx, numberID, "+447700900555", localIDFor("$new:example.com"), "first")
	if err != nil || nt.Phone != "+447700900555" || nm.Text != "first" {
		t.Fatalf("start chat: %+v %+v %v", nt, nm, err)
	}
	for _, r := range h.fake.Requests() {
		if r.Sub != "alice" {
			t.Fatalf("%s %s was signed as %q, not alice", r.Method, r.Path, r.Sub)
		}
	}
}

func TestFeedBecomesEvents(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.SenderNames = map[string]string{"autoreply": "Auto-reply"} })
	h.follow()
	time.Sleep(200 * time.Millisecond) // the loop takes its cursor first

	in := h.fake.Receive(h.direct.Id, fakel2d.Message{Text: "hi from the contact"})
	evt := h.next()
	if evt.ID != networkid.MessageID(in.Id) || evt.Sender.Sender != phoneID(contact) || evt.Sender.IsFromMe {
		t.Fatalf("contact message: id %s sender %+v", evt.ID, evt.Sender)
	}

	h.fake.Receive(h.other.Id, fakel2d.Message{Text: "not bridged"})
	h.quiet()

	h.fake.Receive(h.direct.Id, fakel2d.Message{Text: "from the inbox", FromMe: true, SentBy: &fakel2d.SentBy{Username: "alice", Name: "Alice"}})
	if evt = h.next(); !evt.Sender.IsFromMe || evt.Sender.SenderLogin != loginID("alice") {
		t.Fatalf("own message from elsewhere must be from me: %+v", evt.Sender)
	}
	h.fake.Receive(h.direct.Id, fakel2d.Message{Text: "auto", FromMe: true, SentBy: &fakel2d.SentBy{Username: "autoreply"}})
	if evt = h.next(); evt.Sender.IsFromMe || evt.Sender.Sender != teamID("autoreply") {
		t.Fatalf("a teammate's message is their ghost: %+v", evt.Sender)
	}
	h.fake.Receive(h.direct.Id, fakel2d.Message{Text: "draft", FromMe: true, State: fakel2d.MessageStateDraft, SentBy: &fakel2d.SentBy{Username: "bot"}})
	h.quiet()

	// A send from Matrix: its placeholder never surfaces, the delivered
	// message comes keyed by the local_id the bridge chose.
	local := localIDFor("$matrix-event:example.com")
	if _, err := h.client.api().Send(context.Background(), h.direct.Id, local, "from matrix", ""); err != nil {
		t.Fatal(err)
	}
	if evt = h.next(); evt.ID != networkid.MessageID("l:"+local) {
		t.Fatalf("a send comes back under its local_id, got %s", evt.ID)
	}
}

func TestExistingMessageDiff(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	m := h.fake.Receive(h.direct.Id, fakel2d.Message{Text: "original"})
	msg := &Message{ID: m.Id, ThreadID: h.direct.Id, NumberID: numberID, Text: "original", Sort: m.Sort}
	part := &database.Message{ID: networkid.MessageID(m.Id), Metadata: metaOf(msg)}

	kinds := func(res bridgev2.UpsertResult) []bridgev2.RemoteEventType {
		var out []bridgev2.RemoteEventType
		for _, e := range res.SubEvents {
			out = append(out, e.GetType())
		}
		return out
	}
	edited := *msg
	edited.Text = "changed"
	res, _ := h.client.handleExisting(ctx, nil, nil, []*database.Message{part}, &edited)
	if got := kinds(res); len(got) != 1 || got[0] != bridgev2.RemoteEventEdit {
		t.Fatalf("edit: %v", got)
	}
	reacted := edited
	reacted.Reactions = []Reacted{{Reactor: "447700900001@c.us", Emoji: "❤️"}}
	res, _ = h.client.handleExisting(ctx, nil, nil, []*database.Message{part}, &reacted)
	if got := kinds(res); len(got) != 1 || got[0] != bridgev2.RemoteEventReactionSync {
		t.Fatalf("reaction: %v", got)
	}
	deleted := reacted
	deleted.Deleted = &Deleted{At: 1}
	res, _ = h.client.handleExisting(ctx, nil, nil, []*database.Message{part}, &deleted)
	if got := kinds(res); len(got) != 1 || got[0] != bridgev2.RemoteEventMessageRemove {
		t.Fatalf("delete: %v", got)
	}
	res, _ = h.client.handleExisting(ctx, nil, nil, []*database.Message{part}, &deleted)
	if got := kinds(res); len(got) != 0 {
		t.Fatalf("the same state again changes nothing: %v", got)
	}
}

func TestResyncRecovers(t *testing.T) {
	h := newHarness(t, nil)
	h.follow()
	time.Sleep(200 * time.Millisecond)
	h.fake.Resync()
	// The loop's next read is refused (410); it takes a fresh cursor and
	// carries on, so a message after that still arrives.
	time.Sleep(200 * time.Millisecond)
	in := h.fake.Receive(h.direct.Id, fakel2d.Message{Text: "after the resync"})
	if evt := h.next(); evt.ID != networkid.MessageID(in.Id) {
		t.Fatalf("got %s after a resync", evt.ID)
	}
}

func TestLocalIDFor(t *testing.T) {
	a, b := localIDFor("$abc:example.com"), localIDFor("$abc:example.com")
	if a != b || !regexp.MustCompile(`^[A-Za-z0-9-]{1,64}$`).MatchString(a) {
		t.Fatalf("local id %q must be stable and valid", a)
	}
}
