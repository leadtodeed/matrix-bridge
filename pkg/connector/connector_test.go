// SPDX-FileCopyrightText: 2026 LeadToDeed Ltd
//
// SPDX-License-Identifier: Apache-2.0

package connector

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"

	"github.com/prometheus/client_golang/prometheus/testutil"
	up "go.mau.fi/util/configupgrade"
	"gopkg.in/yaml.v3"
	"maunium.net/go/mautrix/bridgev2/status"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/leadtodeed/matrix-bridge/internal/fakel2d"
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

	mu      sync.Mutex
	bridged map[networkid.MessageID]bool
	states  []status.BridgeStateEvent
}

func (h *harness) lastState() status.BridgeStateEvent {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.states) == 0 {
		return ""
	}
	return h.states[len(h.states)-1]
}

func (h *harness) sawState(st status.BridgeStateEvent) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Contains(h.states, st)
}

func TestMain(m *testing.M) {
	backoffBase, backoffMax = 10*time.Millisecond, 100*time.Millisecond
	os.Exit(m.Run())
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
		MessagesURL: srv.URL, UserAgent: "matrix-bridge-test", Tenant: tenant,
		JWT:           JWTConfig{Secret: secret, Audience: tenant + ".leadtodeed.ai", TTL: time.Hour},
		Numbers:       []NumberConfig{{ID: numberID, AllowedThreads: []int64{h.direct.Id}}},
		BackfillLimit: 50,
		Logins:        []LoginConfig{{MXID: "@alice:example.com", Username: "alice", Email: "alice@example.com"}},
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
	h.bridged = map[networkid.MessageID]bool{}
	h.client.emit = func(evt bridgev2.RemoteEvent) {
		if m, ok := evt.(*simplevent.Message[*Message]); ok {
			h.mu.Lock()
			h.bridged[m.ID] = true
			h.mu.Unlock()
		}
		h.events <- evt
	}
	h.client.hasRoom = func(context.Context, networkid.PortalKey) bool { return false }
	h.client.saveLogin = func(context.Context) error { return nil }
	h.client.sendState = func(bs status.BridgeState) {
		h.mu.Lock()
		h.states = append(h.states, bs.StateEvent)
		h.mu.Unlock()
	}
	h.client.roomThreads = func(context.Context) ([]int64, error) { return []int64{h.direct.Id}, nil }
	h.client.known = func(_ context.Context, id networkid.MessageID) bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.bridged[id]
	}
	return h
}

// collect gathers events until done says it has what it waits for.
func (h *harness) collect(done func([]bridgev2.RemoteEvent) bool) []bridgev2.RemoteEvent {
	h.t.Helper()
	var got []bridgev2.RemoteEvent
	timeout := time.After(5 * time.Second)
	for !done(got) {
		select {
		case evt := <-h.events:
			got = append(got, evt)
		case <-timeout:
			h.t.Fatalf("waited for events; got %d", len(got))
		}
	}
	return got
}

func upserted(evts []bridgev2.RemoteEvent, id networkid.MessageID) bool {
	for _, e := range evts {
		if m, ok := e.(*simplevent.Message[*Message]); ok && m.Type == bridgev2.RemoteEventMessageUpsert && m.ID == id {
			return true
		}
	}
	return false
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
	}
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
	if _, err = s.Send(ctx, h.direct.Id, "$not:a-local-id", "x", "", nil); err == nil || !strings.Contains(err.Error(), "400") {
		t.Fatalf("an invalid local_id must be refused, got %v", err)
	}
	sent, err := s.Send(ctx, h.direct.Id, localIDFor("$event:example.com"), "hello", "", nil)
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
	if evt.ID != waID(numberID, in.Id) || evt.Sender.Sender != phoneID(contact) || evt.Sender.IsFromMe {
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
	if _, err := h.client.api().Send(context.Background(), h.direct.Id, local, "from matrix", "", nil); err != nil {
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
	if e := res.SubEvents[0].(*simplevent.Message[*Message]); !e.Sender.ForceEditOrigSender {
		t.Fatal("an edit must be sent as the message's original sender")
	}
	if part.Metadata.(*MessageMetadata).Text != "original" {
		t.Fatal("an edit's text is saved with the edit, not before it is made")
	}
	editContent(t, res.SubEvents[0], part) // bridgev2 makes it
	reacted := edited
	reacted.Reactions = []Reacted{{Reactor: "447700900001@c.us", Emoji: "❤️"}}
	res, _ = h.client.handleExisting(ctx, nil, nil, []*database.Message{part}, &reacted)
	if got := kinds(res); len(got) != 1 || got[0] != bridgev2.RemoteEventReactionSync {
		t.Fatalf("reaction: %v", got)
	}
	deleted := reacted
	deleted.Deleted = &Deleted{At: 1, How: "sender"}
	res, _ = h.client.handleExisting(ctx, nil, nil, []*database.Message{part}, &deleted)
	if got := kinds(res); len(got) != 1 || got[0] != bridgev2.RemoteEventEdit {
		t.Fatalf("a delete is marked by default: %v", got)
	}
	marked := editContent(t, res.SubEvents[0], part)
	if !strings.Contains(marked.Body, "Deleted") || !strings.Contains(marked.Body, "changed") || !strings.Contains(marked.FormattedBody, "<del>changed</del>") {
		t.Fatalf("marked: %+v", marked)
	}
	res, _ = h.client.handleExisting(ctx, nil, nil, []*database.Message{part}, &deleted)
	if got := kinds(res); len(got) != 0 {
		t.Fatalf("the same state again changes nothing: %v", got)
	}

	h.client.conn.Cfg.DeletedMessages = "redact"
	part = &database.Message{ID: networkid.MessageID(m.Id), Metadata: metaOf(msg)}
	res, _ = h.client.handleExisting(ctx, nil, nil, []*database.Message{part}, &deleted)
	if got := kinds(res); len(got) != 2 || got[0] != bridgev2.RemoteEventMessageRemove {
		t.Fatalf("redact removes it (and syncs its reactions): %v", got)
	}
	if _, err := h.client.convertMessage(ctx, nil, nil, &deleted); err != bridgev2.ErrIgnoringRemoteEvent {
		t.Fatalf("a message first seen deleted is not posted when redacting: %v", err)
	}
	h.client.conn.Cfg.DeletedMessages = ""
	cm, err := h.client.convertMessage(ctx, nil, nil, &deleted)
	if err != nil || !strings.Contains(cm.Parts[0].Content.Body, "Deleted") {
		t.Fatalf("a message first seen deleted is posted marked: %v %v", cm, err)
	}
}

// editContent is what an edit event makes the message, made on part
// (nil: a throwaway) as bridgev2 would.
func editContent(t *testing.T, evt bridgev2.RemoteEvent, part *database.Message) *event.MessageEventContent {
	t.Helper()
	e, ok := evt.(*simplevent.Message[*Message])
	if !ok || e.ConvertEditFunc == nil {
		t.Fatalf("not an edit: %T", evt)
	}
	if part == nil {
		part = &database.Message{}
	}
	ce, err := e.ConvertEditFunc(context.Background(), nil, nil, []*database.Message{part}, e.Data)
	if err != nil {
		t.Fatal(err)
	}
	return ce.ModifiedParts[0].Content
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
	if evt := h.next(); evt.ID != waID(numberID, in.Id) {
		t.Fatalf("got %s after a resync", evt.ID)
	}
}

func TestLocalIDFor(t *testing.T) {
	a, b := localIDFor("$abc:example.com"), localIDFor("$abc:example.com")
	if a != b || !regexp.MustCompile(`^[A-Za-z0-9-]{1,64}$`).MatchString(a) {
		t.Fatalf("local id %q must be stable and valid", a)
	}
}

func TestSeveralNumbers(t *testing.T) {
	h := newHarness(t, func(c *Config) {
		c.Numbers = append(c.Numbers, NumberConfig{ID: "wa-s2", All: true})
	})
	second := h.fake.AddThread(fakel2d.Thread{NumberId: "wa-s2", Phone: stranger, ChatId: "447700900999@c.us"})
	third := h.fake.AddThread(fakel2d.Thread{NumberId: "wa-s3", Phone: contact, ChatId: "447700900001@c.us"})
	h.follow()
	time.Sleep(200 * time.Millisecond)

	h.fake.Receive(third.Id, fakel2d.Message{Text: "a number not bridged"})
	on1 := h.fake.Receive(h.direct.Id, fakel2d.Message{Text: "on the first number"})
	if evt := h.next(); evt.ID != waID(numberID, on1.Id) {
		t.Fatalf("first number: %s", evt.ID)
	}
	on2 := h.fake.Receive(second.Id, fakel2d.Message{Text: "from the phone", FromMe: true})
	evt := h.next()
	if evt.ID != waID("wa-s2", on2.Id) || evt.Sender.Sender != numberGhost("wa-s2") {
		t.Fatalf("second number, everything bridged: %s from %s", evt.ID, evt.Sender.Sender)
	}
	h.quiet()

	// A chat started from Matrix goes from the login's number, or the one named.
	res, err := h.client.ResolveIdentifier(context.Background(), "wa-s3:+447700900777", false)
	if err == nil || res != nil {
		t.Fatal("a number that is not bridged cannot start chats")
	}
	if num, digits, ok := h.client.pendingChat(&bridgev2.Portal{Portal: &database.Portal{PortalKey: networkid.PortalKey{ID: "new:wa-s2:447700900777"}}}); !ok || num != "wa-s2" || digits != "447700900777" {
		t.Fatalf("pending chat: %s %s %v", num, digits, ok)
	}
	if num, _, _ := h.client.pendingChat(&bridgev2.Portal{Portal: &database.Portal{PortalKey: networkid.PortalKey{ID: "new:447700900777"}}}); num != numberID {
		t.Fatalf("a 0.x pending chat is the first number's, got %s", num)
	}
}

func TestReconcileAfterAGap(t *testing.T) {
	h := newHarness(t, nil)
	h.follow()
	time.Sleep(200 * time.Millisecond)
	seen := h.fake.Receive(h.direct.Id, fakel2d.Message{Text: "seen before the gap"})
	h.next()

	// The feed goes away: the long poll in flight is answered, the next fail.
	h.fake.FailNext("/sync", -1, http.StatusServiceUnavailable, "")
	h.fake.Receive(h.other.Id, fakel2d.Message{Text: "ends the long poll"})
	waitFor(t, func() bool { return h.fake.Failed() > 0 })

	missed := h.fake.Receive(h.direct.Id, fakel2d.Message{Text: "while the feed was away"})
	_ = h.fake.Update(h.direct.Id, seen.Id, func(m *fakel2d.Message) {
		m.Reactions = append(m.Reactions, fakel2d.Reaction{Emoji: "👍", Reactor: "447700900001@c.us", Ts: time.Now().UnixMilli()})
	})
	// And it comes back rebuilt: our cursor is answered 410.
	h.fake.Resync()
	h.fake.Heal()
	resyncs := testutil.ToFloat64(metricResyncs.WithLabelValues("alice", "resync"))

	h.collect(func(evts []bridgev2.RemoteEvent) bool {
		synced := false
		for _, e := range evts {
			if rs, ok := e.(*simplevent.ReactionSync); ok && rs.TargetMessage == waID(numberID, seen.Id) {
				synced = true
			}
		}
		return synced && upserted(evts, waID(numberID, missed.Id))
	})
	if got := testutil.ToFloat64(metricResyncs.WithLabelValues("alice", "resync")); got < resyncs {
		t.Fatalf("resyncs metric went from %v to %v", resyncs, got)
	}
	// And the feed goes on from the new cursor.
	after := h.fake.Receive(h.direct.Id, fakel2d.Message{Text: "after"})
	h.collect(func(evts []bridgev2.RemoteEvent) bool { return upserted(evts, waID(numberID, after.Id)) })
}

func TestRetries(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	s := h.client.api()

	// Passing failures are tried again in place.
	h.fake.FailNext("/threads/", 2, http.StatusServiceUnavailable, "")
	if _, _, err := s.Thread(ctx, h.direct.Id); err != nil {
		t.Fatalf("two 503s then an answer: %v", err)
	}
	// Retry-After is honoured.
	before := testutil.ToFloat64(metricRetries.WithLabelValues("429"))
	h.fake.FailNext("/messages", 1, http.StatusTooManyRequests, "1")
	start := time.Now()
	if _, err := s.Send(ctx, h.direct.Id, localIDFor("$retry:example.com"), "hi", "", nil); err != nil {
		t.Fatal(err)
	}
	if waited := time.Since(start); waited < 900*time.Millisecond {
		t.Fatalf("Retry-After: 1 was not waited (%s)", waited)
	}
	if got := testutil.ToFloat64(metricRetries.WithLabelValues("429")); got != before+1 {
		t.Fatalf("retries metric: %v -> %v", before, got)
	}
	// A wait longer than a request should sit out is the caller's.
	h.fake.FailNext("/messages", 1, http.StatusServiceUnavailable, "3600")
	start = time.Now()
	if _, err := s.Send(ctx, h.direct.Id, localIDFor("$later:example.com"), "hi", "", nil); err == nil || time.Since(start) > time.Second {
		t.Fatalf("a long Retry-After is returned at once, got %v after %s", err, time.Since(start))
	}
	// A refusal is not retried.
	failed := h.fake.Failed()
	h.fake.FailNext("/messages", 1, http.StatusForbidden, "")
	if _, err := s.Send(ctx, h.direct.Id, localIDFor("$refused:example.com"), "hi", "", nil); err == nil || !unauthorized(err) {
		t.Fatalf("403: %v", err)
	}
	if h.fake.Failed() != failed+1 {
		t.Fatal("a 403 was tried again")
	}
	// Each send went once, whatever the retries: the inbox dedupes by local_id.
	sends := map[string]int{}
	for _, r := range h.fake.Requests() {
		if r.Method == http.MethodPost {
			sends[r.Body["local_id"].(string)]++
		}
	}
	if sends[localIDFor("$retry:example.com")] != 1 {
		t.Fatalf("sends reaching the inbox: %v", sends)
	}
}

func TestOneNumberConfigIsUpgraded(t *testing.T) {
	old := `messages_url: https://messages.example.com
tenant: acme
number_id: wa-s2
allowed_threads: [1, 4081]
test_numbers: ["+447700900001"]
`
	upgrade := func(src string) Config {
		var base, cfg yaml.Node
		if err := yaml.Unmarshal([]byte(exampleConfig), &base); err != nil {
			t.Fatal(err)
		}
		if err := yaml.Unmarshal([]byte(src), &cfg); err != nil {
			t.Fatal(err)
		}
		upgradeConfig(up.NewHelper(&base, &cfg))
		out, err := yaml.Marshal(&base)
		if err != nil {
			t.Fatal(err)
		}
		var c Config
		if err = yaml.Unmarshal(out, &c); err != nil {
			t.Fatal(err)
		}
		return c
	}
	c := upgrade(old + "user_agent: l2d-matrix-bridge/0.1\n")
	if c.UserAgent != "" {
		t.Fatalf("0.x's example user agent gives way to the versioned default, got %q", c.UserAgent)
	}
	if len(c.Numbers) != 1 || c.Numbers[0].ID != "wa-s2" || len(c.Numbers[0].AllowedThreads) != 2 ||
		c.Numbers[0].AllowedThreads[1] != 4081 || c.Numbers[0].TestNumbers[0] != "+447700900001" || c.Tenant != "acme" {
		t.Fatalf("upgraded: %+v", c.Numbers)
	}
	c = upgrade("tenant: acme\nnumbers:\n  - id: wa-s1\n    all: true\n  - id: wa-s2\n")
	if len(c.Numbers) != 2 || !c.Numbers[0].All || c.Numbers[1].ID != "wa-s2" {
		t.Fatalf("numbers kept: %+v", c.Numbers)
	}
}

func TestValidateConfig(t *testing.T) {
	good := Config{Tenant: "acme", MessagesURL: "https://messages.example.com", Numbers: []NumberConfig{{ID: "wa-s1"}}}
	if err := (&Connector{Cfg: good}).ValidateConfig(); err != nil {
		t.Fatal(err)
	}
	bad := good
	bad.Numbers = []NumberConfig{{ID: "wa-s1"}, {ID: "wa-s1"}, {ID: "a/b"}}
	bad.Logins = []LoginConfig{{Username: "alice", Number: "wa-s9"}}
	bad.BackfillLimit = 500
	err := (&Connector{Cfg: bad}).ValidateConfig()
	for _, want := range []string{"wa-s1 twice", `"a/b"`, "wa-s9", "backfill_limit"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("want %q in %v", want, err)
		}
	}
}

// fakeMatrix is the homeserver's media repository, for uploads.
type fakeMatrix struct {
	bridgev2.MatrixAPI
	mu      sync.Mutex
	uploads map[id.ContentURIString][]byte
}

func (fm *fakeMatrix) UploadMedia(_ context.Context, _ id.RoomID, data []byte, _, _ string) (id.ContentURIString, *event.EncryptedFileInfo, error) {
	fm.mu.Lock()
	defer fm.mu.Unlock()
	if fm.uploads == nil {
		fm.uploads = map[id.ContentURIString][]byte{}
	}
	url := id.ContentURIString(fmt.Sprintf("mxc://example.com/%d", len(fm.uploads)+1))
	fm.uploads[url] = data
	return url, nil, nil
}

func TestFilesFromWhatsApp(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	fm := &fakeMatrix{}
	portal := &bridgev2.Portal{Portal: &database.Portal{MXID: "!room:example.com"}}
	h.follow()
	time.Sleep(200 * time.Millisecond)

	photo := []byte("\xff\xd8\xff a photo")
	h.fake.ReceiveFile(h.direct.Id, fakel2d.Message{Text: "the kitchen"}, "kitchen.jpg", "image/jpeg", photo)
	evt := h.next()
	cm, err := evt.ConvertMessageFunc(ctx, portal, fm, evt.Data)
	if err != nil {
		t.Fatal(err)
	}
	ct := cm.Parts[0].Content
	if ct.MsgType != event.MsgImage || ct.FileName != "kitchen.jpg" || ct.Body != "the kitchen" ||
		string(fm.uploads[ct.URL]) != string(photo) || ct.Info.MimeType != "image/jpeg" {
		t.Fatalf("a stored photo becomes the image with its caption: %+v", ct)
	}

	// A file the inbox is still fetching is a line, and the file once it has it.
	pending := h.fake.ReceiveFile(h.direct.Id, fakel2d.Message{Kind: "ptt"}, "", "audio/ogg", nil)
	evt = h.next()
	cm, _ = evt.ConvertMessageFunc(ctx, portal, fm, evt.Data)
	if ct = cm.Parts[0].Content; ct.MsgType != event.MsgText || !strings.Contains(ct.Body, "voice note") {
		t.Fatalf("a file not there yet is a line: %+v", ct)
	}
	part := &database.Message{ID: evt.ID, Metadata: cm.Parts[0].DBMetadata}
	voice := []byte("OggS a voice note")
	if err = h.fake.StoreFile(h.direct.Id, pending.Id, voice); err != nil {
		t.Fatal(err)
	}
	evt = h.next()
	res, _ := evt.HandleExistingFunc(ctx, portal, fm, []*database.Message{part}, evt.Data)
	if len(res.SubEvents) != 1 {
		t.Fatalf("the file arriving is one edit, got %d events", len(res.SubEvents))
	}
	ct = editContent(t, res.SubEvents[0], part)
	if ct.MsgType != event.MsgAudio || ct.MSC3245Voice == nil || string(fm.uploads[ct.URL]) != string(voice) {
		t.Fatalf("the edit is the voice note: %+v", ct)
	}
	// A new caption keeps the file.
	evt.Data.Text = "with words"
	res, _ = evt.HandleExistingFunc(ctx, portal, fm, []*database.Message{part}, evt.Data)
	if ct = editContent(t, res.SubEvents[0], part); ct.MsgType != event.MsgAudio || ct.Body != "with words" || ct.URL == "" {
		t.Fatalf("caption edit: %+v", ct)
	}
}

func TestFilesToWhatsApp(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	doc := []byte("%PDF-1.7 a floor plan")
	h.client.download = func(_ context.Context, uri id.ContentURIString, _ *event.EncryptedFileInfo) ([]byte, error) {
		if uri != "mxc://example.com/plan" {
			return nil, fmt.Errorf("unknown %s", uri)
		}
		return doc, nil
	}
	send := func(evtID id.EventID, ct *event.MessageEventContent) (*bridgev2.MatrixMessageResponse, error) {
		return h.client.HandleMatrixMessage(ctx, &bridgev2.MatrixMessage{MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
			Event: &event.Event{ID: evtID}, Content: ct,
			Portal: &bridgev2.Portal{Portal: &database.Portal{PortalKey: h.client.portalKey(h.direct.Id)}},
		}})
	}
	resp, err := send("$plan:example.com", &event.MessageEventContent{MsgType: event.MsgFile, Body: "the plan, signed", FileName: "plan.pdf",
		URL: "mxc://example.com/plan", Info: &event.FileInfo{MimeType: "application/pdf", Size: len(doc)}})
	if err != nil {
		t.Fatal(err)
	}
	msgs := h.fake.Messages(h.direct.Id)
	got := msgs[len(msgs)-1]
	if got.Media == nil || got.Media.Name != "plan.pdf" || got.Text != "the plan, signed" || string(h.fake.File(got.Id)) != string(doc) {
		t.Fatalf("in the inbox: %+v", got)
	}
	if meta := resp.DB.Metadata.(*MessageMetadata); meta.MediaURL != "mxc://example.com/plan" || meta.Text != "the plan, signed" {
		t.Fatalf("kept: %+v", meta)
	}
	h.client.conn.Cfg.MaxFileBytes = 4
	if _, err = send("$big:example.com", &event.MessageEventContent{MsgType: event.MsgFile, Body: "big.pdf", FileName: "big.pdf",
		URL: "mxc://example.com/plan"}); err == nil || !strings.Contains(err.Error(), "larger") {
		t.Fatalf("too large: %v", err)
	}
}

func TestSeveralLoginsAgreeOnSenders(t *testing.T) {
	h := newHarness(t, func(c *Config) {
		c.Logins = append(c.Logins, LoginConfig{MXID: "@bob:example.com", Username: "bob", Email: "bob@example.com"})
	})
	login := &bridgev2.UserLogin{
		UserLogin: &database.UserLogin{ID: loginID("bob"), Metadata: &UserLoginMetadata{Username: "bob"}},
		Log:       zerolog.Nop(),
	}
	if err := h.client.conn.LoadUserLogin(context.Background(), login); err != nil {
		t.Fatal(err)
	}
	bob := login.Client.(*Client)
	th := &Thread{ID: h.direct.Id, NumberID: numberID, Phone: contact}
	byBob := &Message{FromMe: true, SentBy: &SentBy{Username: "bob", Name: "Bob"}, NumberID: numberID}
	a, b := h.client.senderOf(th, byBob), bob.senderOf(th, byBob)
	if a.Sender != b.Sender || a.SenderLogin != loginID("bob") || b.SenderLogin != loginID("bob") || a.IsFromMe || !b.IsFromMe {
		t.Fatalf("alice sees %+v, bob %+v", a, b)
	}
	// Each signs as itself.
	if _, err := bob.api().Send(context.Background(), h.direct.Id, localIDFor("$bob:example.com"), "from bob", "", nil); err != nil {
		t.Fatal(err)
	}
	reqs := h.fake.Requests()
	if last := reqs[len(reqs)-1]; last.Sub != "bob" {
		t.Fatalf("bob's send was signed as %q", last.Sub)
	}
}

func TestFilesCanBeSentFromMatrix(t *testing.T) {
	h := newHarness(t, nil)
	caps := h.client.GetCapabilities(context.Background(), nil)
	for _, mt := range []event.CapabilityMsgType{"m.image", "m.video", "m.audio", "m.file", event.CapMsgVoice} {
		if f := caps.File[mt]; f == nil || f.MaxSize != defaultMaxFileBytes || f.Caption != event.CapLevelFullySupported {
			t.Fatalf("bridgev2 refuses %s without its capability: %+v", mt, f)
		}
	}
}

func TestAnOlderStateIsNotApplied(t *testing.T) {
	h := newHarness(t, nil)
	part := &database.Message{ID: "wa-s1/x", Metadata: &MessageMetadata{Text: "new", Seq: 10}}
	stale := &Message{ID: "x", ThreadID: h.direct.Id, NumberID: numberID, Text: "old", seq: 9}
	if res, _ := h.client.handleExisting(context.Background(), nil, nil, []*database.Message{part}, stale); len(res.SubEvents) != 0 || res.SaveParts {
		t.Fatalf("a login behind the others must not undo newer state: %+v", res)
	}
	stale.seq = 11
	if res, _ := h.client.handleExisting(context.Background(), nil, nil, []*database.Message{part}, stale); len(res.SubEvents) != 1 {
		t.Fatalf("a newer one is: %+v", res)
	}
}

func TestOversizedFileIsAskedForOnce(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.MaxFileBytes = 4 })
	ctx := context.Background()
	in := h.fake.ReceiveFile(h.direct.Id, fakel2d.Message{}, "big.mp4", "video/mp4", []byte("far more than four bytes"))
	_ = h.fake.Update(h.direct.Id, in.Id, func(m *fakel2d.Message) { m.Media.Size = 0 }) // "not known"
	msgs := h.fake.Messages(h.direct.Id)
	m := &Message{ID: in.Id, ThreadID: h.direct.Id, NumberID: numberID, Kind: "video",
		Media: &Media{State: "stored", Name: "big.mp4", Mimetype: "video/mp4", Size: msgs[len(msgs)-1].Media.Size}}
	portal := &bridgev2.Portal{Portal: &database.Portal{MXID: "!room:example.com"}}
	cm, err := h.client.convertMessage(ctx, portal, &fakeMatrix{}, m)
	if err != nil {
		t.Fatal(err)
	}
	meta := cm.Parts[0].DBMetadata.(*MessageMetadata)
	if got := h.fake.Hits("/media"); got != 1 || !meta.MediaFailed || cm.Parts[0].Content.MsgType != event.MsgText {
		t.Fatalf("asked %d times, failed for good %v, content %+v", got, meta.MediaFailed, cm.Parts[0].Content)
	}
	part := &database.Message{ID: msgID(m), Metadata: meta}
	_, _ = h.client.handleExisting(ctx, portal, &fakeMatrix{}, []*database.Message{part}, m)
	if got := h.fake.Hits("/media"); got != 1 {
		t.Fatalf("a file that will not come is not asked for again on the message's next change: %d", got)
	}
}

func TestReconcile(t *testing.T) {
	const newcomer = "+447700900321"
	h := newHarness(t, func(c *Config) { c.Numbers[0].TestNumbers = []string{newcomer} })
	ctx := context.Background()
	gap := time.Now().Add(-time.Hour)
	before := time.Now().Add(-2 * time.Hour)

	known := h.fake.Receive(h.direct.Id, fakel2d.Message{Text: "in the room", Ts: before.UnixMilli(), CreatedAt: before,
		Reactions: []fakel2d.Reaction{{Emoji: "👍", Reactor: "447700900001@c.us", Ts: before.UnixMilli()}}})
	h.bridged[waID(numberID, known.Id)] = true
	_ = h.fake.Update(h.direct.Id, known.Id, func(m *fakel2d.Message) { m.Reactions = []fakel2d.Reaction{} }) // taken off in the gap
	old := h.fake.Receive(h.direct.Id, fakel2d.Message{Text: "before the room", Ts: before.UnixMilli(), CreatedAt: before})
	late := h.fake.Receive(h.direct.Id, fakel2d.Message{Text: "from a phone that was offline", Ts: before.UnixMilli()})
	fresh := h.fake.Receive(h.direct.Id, fakel2d.Message{Text: "in the gap"})
	started := h.fake.AddThread(fakel2d.Thread{Phone: newcomer, ChatId: "447700900321@c.us"})
	first := h.fake.Receive(started.Id, fakel2d.Message{Text: "a conversation begun in the gap"})
	h.client.roomThreads = func(context.Context) ([]int64, error) { return []int64{h.direct.Id, 424242}, nil } // 424242: no more

	snap, err := h.client.api().Snapshot(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	failed, err := h.client.reconcile(ctx, gap, nil, snap)
	if err != nil || len(failed) != 0 {
		t.Fatalf("a room that is no more is skipped, not retried: %v %v", failed, err)
	}
	var evts []bridgev2.RemoteEvent
	for len(h.events) > 0 {
		evts = append(evts, <-h.events)
	}
	for _, m := range []fakel2d.Message{known, late, fresh, first} {
		if !upserted(evts, waID(m.NumberId, m.Id)) {
			t.Errorf("%q was not reconciled", m.Text)
		}
	}
	if upserted(evts, waID(numberID, old.Id)) {
		t.Error("a message older than the gap that the room never had is not added")
	}
}

func TestReconcileRetriesWhatFailed(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	h.client.markReconcile(ctx, time.Now().Add(-time.Hour), "test")
	if h.client.readMeta().ReconcileFrom == 0 {
		t.Fatal("a reconcile asked for is kept with the login, for a restart")
	}
	h.fake.FailNext(fmt.Sprintf("/threads/%d", h.direct.Id), 4, http.StatusServiceUnavailable, "")
	h.client.reconcileIfDue(ctx, nil)
	if !h.client.reconcilePending() || !h.client.reconcileRooms[h.direct.Id] {
		t.Fatal("the room that failed is kept to try again")
	}
	h.client.reconcileIfDue(ctx, nil) // not due yet: backing off
	if h.fake.Failed() != 4 {
		t.Fatalf("tried again at once: %d failures answered", h.fake.Failed())
	}
	time.Sleep(150 * time.Millisecond)
	h.client.reconcileIfDue(ctx, nil)
	if h.client.reconcilePending() || h.client.readMeta().ReconcileFrom != 0 {
		t.Fatal("done once the room could be read")
	}
}

func TestStateFollowsTheSession(t *testing.T) {
	h := newHarness(t, nil)
	h.fake.FailNext("/sync", -1, http.StatusServiceUnavailable, "")
	h.follow()
	waitFor(t, func() bool { return h.sawState(status.StateTransientDisconnect) })
	h.fake.Heal()
	waitFor(t, func() bool { return h.lastState() == status.StateConnected })

	h.fake.FailNext("/sync", -1, http.StatusUnauthorized, "")
	h.fake.Receive(h.other.Id, fakel2d.Message{Text: "ends the long poll"})
	waitFor(t, func() bool { return h.lastState() == status.StateBadCredentials })
	if h.client.IsLoggedIn() {
		t.Fatal("a refused session is not logged in")
	}
}

func TestOtherPeopleStayInTheRoom(t *testing.T) {
	h := newHarness(t, func(c *Config) {
		c.Logins = append(c.Logins, LoginConfig{MXID: "@bob:example.com", Username: "bob"})
	})
	info, err := h.client.GetChatInfo(context.Background(), &bridgev2.Portal{Portal: &database.Portal{PortalKey: h.client.portalKey(h.direct.Id)}})
	if err != nil {
		t.Fatal(err)
	}
	if info.Members.IsFull {
		t.Fatal("a full member list makes bridgev2 kick everybody not on it")
	}
	var logins []networkid.UserLoginID
	for _, m := range info.Members.Members {
		if m.SenderLogin != "" {
			logins = append(logins, m.SenderLogin)
		}
	}
	if !slices.Contains(logins, loginID("alice")) || !slices.Contains(logins, loginID("bob")) {
		t.Fatalf("every login is a member: %v", logins)
	}
}
