// SPDX-FileCopyrightText: 2026 LeadToDeed Ltd
//
// SPDX-License-Identifier: Apache-2.0

// Package fakel2d is an in-memory stand-in for LeadToDeed's inbox (the apps
// API, /api/v1), for tests. Its routes and JSON types are generated from
// L2D's published OpenAPI document (l2d-openapi.json, see
// generate.go); only the routes the bridge calls do anything, the rest answer
// 501. Start validates every request and response against that document, so
// the fake cannot drift from the contract without a test noticing.
package fakel2d

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
)

// Fake is one tenant's inbox on one number.
type Fake struct {
	Unimplemented

	Tenant   string // e.g. "acme"
	NumberID string // e.g. "wa-s1"
	Number   string // e.g. "+447700900000"
	// Secret, when set, is the tenant's HS256 secret: requests must carry a
	// tenant JWT signed with it (aud = Tenant + ".leadtodeed.ai").
	Secret string
	// AutoDeliver turns each send into WhatsApp's message at once (the
	// placeholder's delete and the real message's upsert on the feed).
	AutoDeliver bool

	mu       sync.Mutex
	changed  chan struct{} // closed and replaced on every change, for long polls
	threads  map[int64]*Thread
	rosters  map[int64]*Roster
	messages map[int64][]*Message
	changes  []SyncChange
	seq      int64
	epoch    int
	nextID   int64
	requests []Request
	failures []*failure
	failed   int
	hits     map[string]int    // requests, by "METHOD /path"
	blobs    map[string][]byte // uploaded, by sha256
	files    map[string][]byte // a message's file, by message id

	// ContractErrors collects every request or response the published
	// document does not allow (filled by Start).
	contractMu     sync.Mutex
	allowed        []string
	ContractErrors []string
}

// Request is a write the fake received, as a test checks it.
type Request struct {
	Method, Path, Sub string
	Body              map[string]any
}

func New(tenant, numberID, number string) *Fake {
	return &Fake{
		Tenant: tenant, NumberID: numberID, Number: number,
		changed:  make(chan struct{}),
		threads:  map[int64]*Thread{},
		rosters:  map[int64]*Roster{},
		messages: map[int64][]*Message{},
		blobs:    map[string][]byte{},
		hits:     map[string]int{},
		files:    map[string][]byte{},
		nextID:   1000,
		// L2D's document makes a delete's key a oneOf whose shapes overlap
		// (a message's {number_id, id} also satisfies the thread and number
		// keys), so the keys the real inbox sends fail it too. Fixed upstream
		// by making the shapes exclusive; until then, not held against the fake.
		allowed: []string{`/key": input matches more than one oneOf schemas`},
	}
}

// Handler is the fake's /api/v1, without contract validation.
func (f *Fake) Handler() http.Handler {
	r := chi.NewRouter()
	return HandlerWithOptions(f, ChiServerOptions{BaseURL: "/api/v1", BaseRouter: r})
}

// Start serves the fake, every exchange checked against the contract.
// Failures set with FailNext come before the contract: an overloaded
// inbox's proxy does not answer by it.
func (f *Fake) Start() *httptest.Server {
	return httptest.NewServer(f.failing(f.validating(f.Handler())))
}

type failure struct {
	path       string
	n, status  int
	retryAfter string
}

// FailNext makes the next n requests whose path contains path answer
// status (with Retry-After when retryAfter is set). n < 0 is until Heal.
func (f *Fake) FailNext(path string, n, status int, retryAfter string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failures = append(f.failures, &failure{path: path, n: n, status: status, retryAfter: retryAfter})
}

// Hits is how many requests reached the fake whose "METHOD /path"
// contains s.
func (f *Fake) Hits(s string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for k, v := range f.hits {
		if strings.Contains(k, s) {
			n += v
		}
	}
	return n
}

// Heal ends every failure FailNext set.
func (f *Fake) Heal() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failures = nil
}

// Failed is how many requests a failure answered.
func (f *Fake) Failed() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.failed
}

func (f *Fake) failing(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.hits[r.Method+" "+r.URL.Path]++
		var hit *failure
		for _, fl := range f.failures {
			if fl.n != 0 && strings.Contains(r.URL.Path, fl.path) {
				hit = fl
				if fl.n > 0 {
					fl.n--
				}
				f.failed++
				break
			}
		}
		f.mu.Unlock()
		if hit == nil {
			next.ServeHTTP(w, r)
			return
		}
		if hit.retryAfter != "" {
			w.Header().Set("Retry-After", hit.retryAfter)
		}
		writeError(w, hit.status, "unavailable", "Try again later.", nil)
	})
}

// --- setting the scene -----------------------------------------------------------

func (f *Fake) now() time.Time { return time.Now().UTC() }

// AddThread puts a conversation on the number and announces it on the feed.
func (f *Fake) AddThread(t Thread) *Thread {
	f.mu.Lock()
	defer f.mu.Unlock()
	if t.Id == 0 {
		f.nextID++
		t.Id = f.nextID
	}
	if t.NumberId == "" {
		t.NumberId = f.NumberID // another number of the tenant when set
	}
	if t.CreatedAt.IsZero() {
		t.CreatedAt = f.now()
	}
	if t.Title == "" {
		t.Title = firstNonEmpty(t.ContactName, t.Phone)
	}
	if t.History == "" {
		t.History = Loaded
	}
	if t.State == "" {
		t.State = Active
	}
	f.threads[t.Id] = &t
	f.emit(SyncChangeKindThread, &t)
	return &t
}

// AddRoster sets a group's members.
func (f *Fake) AddRoster(r Roster) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rosters[r.ThreadId] = &r
	f.emit(SyncChangeKindRoster, &r)
}

// Receive is a message arriving in a conversation (from the contact, or from
// the number's phone or another app: set FromMe/SentBy accordingly).
func (f *Fake) Receive(threadID int64, m Message) Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	return *f.store(threadID, m)
}

// ReceiveFile is a message with a file. With data nil the inbox is still
// fetching it (media.state fetching) until StoreFile.
func (f *Fake) ReceiveFile(threadID int64, m Message, name, mimetype string, data []byte) Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	m.Media = &Media{Name: name, Mimetype: mimetype, State: MediaStateFetching, Size: int64(len(data))}
	if m.Kind == "" {
		m.Kind = kindOf(mimetype)
	}
	if data != nil {
		m.Media.State = MediaStateStored
	}
	stored := f.store(threadID, m)
	if data != nil {
		f.files[stored.Id] = data
	}
	return *stored
}

// StoreFile is the inbox getting a file it was fetching.
func (f *Fake) StoreFile(threadID int64, id string, data []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	m := f.find(threadID, id)
	if m == nil || m.Media == nil {
		return fmt.Errorf("no message with a file %s in thread %d", id, threadID)
	}
	f.files[id] = data
	m.Media.State, m.Media.Size = MediaStateStored, int64(len(data))
	f.emitMessage(m)
	return nil
}

// File is a message's file as the inbox holds it.
func (f *Fake) File(id string) []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.files[id]
}

func kindOf(mimetype string) string {
	switch {
	case strings.HasPrefix(mimetype, "image/"):
		return "image"
	case strings.HasPrefix(mimetype, "video/"):
		return "video"
	case strings.HasPrefix(mimetype, "audio/"):
		return "audio"
	}
	return "document"
}

// Update changes a stored message the way WhatsApp would (an edit from the
// phone, a reaction, a tick, a delete) and puts it on the feed again.
func (f *Fake) Update(threadID int64, id string, change func(*Message)) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	m := f.find(threadID, id)
	if m == nil {
		return fmt.Errorf("no message %s in thread %d", id, threadID)
	}
	change(m)
	f.emitMessage(m)
	return nil
}

// Resync makes every cursor handed out so far answer 410, as a rebuilt feed would.
func (f *Fake) Resync() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.epoch++
}

// Requests are the writes received so far.
func (f *Fake) Requests() []Request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Request(nil), f.requests...)
}

// Messages is a conversation's messages, oldest first.
func (f *Fake) Messages(threadID int64) []Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]Message, 0, len(f.messages[threadID]))
	for _, m := range f.messages[threadID] {
		out = append(out, *m)
	}
	return out
}

// --- internals --------------------------------------------------------------------

func firstNonEmpty(s ...string) string {
	for _, x := range s {
		if x != "" {
			return x
		}
	}
	return ""
}

// store files a message under its conversation with a place in it.
func (f *Fake) store(threadID int64, m Message) *Message {
	f.nextID++
	if m.Id == "" {
		m.Id = fmt.Sprintf("wa-%d", f.nextID)
	}
	now := f.now()
	if m.Ts == 0 {
		m.Ts = now.UnixMilli()
	}
	if m.CreatedAt.IsZero() {
		m.CreatedAt = now
	}
	if m.Kind == "" {
		m.Kind = "chat"
	}
	if m.State == MessageStateEmpty {
		m.State = MessageStateSent
	}
	m.ThreadId = threadID
	m.NumberId = f.NumberID
	if t := f.threads[threadID]; t != nil {
		m.NumberId = t.NumberId
	}
	m.Sort = fmt.Sprintf("%016d.%016d.%s", m.Ts, f.nextID, m.Id)
	if m.Mentions == nil {
		m.Mentions = []Mention{}
	}
	if m.Reactions == nil {
		m.Reactions = []Reaction{}
	}
	if m.Versions == nil {
		m.Versions = []EarlierVersion{}
	}
	stored := &m
	f.messages[threadID] = append(f.messages[threadID], stored)
	sort.SliceStable(f.messages[threadID], func(i, j int) bool {
		return f.messages[threadID][i].Sort < f.messages[threadID][j].Sort
	})
	if t := f.threads[threadID]; t != nil {
		at := time.UnixMilli(m.Ts).UTC()
		t.LastMessageAt = &at
		t.Preview = m.Text
		f.emit(SyncChangeKindThread, t)
	}
	f.emitMessage(stored)
	return stored
}

func (f *Fake) find(threadID int64, id string) *Message {
	for _, m := range f.messages[threadID] {
		if m.Id == id {
			return m
		}
	}
	return nil
}

func (f *Fake) emitMessage(m *Message) { f.emit(SyncChangeKindMessage, m) }

// emit appends a change to the feed and wakes long polls; f.mu is held.
func (f *Fake) emit(kind SyncChangeKind, v any) {
	f.seq++
	ch := SyncChange{Seq: f.seq, Kind: kind, Op: SyncChangeOpUpsert, Data: &SyncChange_Data{}}
	switch v := v.(type) {
	case *Message:
		_ = ch.Data.FromMessage(*v)
	case *Thread:
		_ = ch.Data.FromThread(*v)
	case *Roster:
		_ = ch.Data.FromRoster(*v)
	}
	f.changes = append(f.changes, ch)
	close(f.changed)
	f.changed = make(chan struct{})
}

// remove takes a message out (a placeholder WhatsApp replaced) and says so.
func (f *Fake) remove(threadID int64, id string) {
	list := f.messages[threadID]
	for i, m := range list {
		if m.Id == id {
			f.messages[threadID] = append(list[:i], list[i+1:]...)
			break
		}
	}
	f.seq++
	key := &SyncChange_Key{}
	number := f.NumberID
	if t := f.threads[threadID]; t != nil {
		number = t.NumberId
	}
	_ = key.FromMessageKey(MessageKey{Id: id, NumberId: number})
	tid := threadID
	f.changes = append(f.changes, SyncChange{Seq: f.seq, Kind: SyncChangeKindMessage, Op: SyncChangeOpDelete, Key: key, ThreadId: &tid})
	close(f.changed)
	f.changed = make(chan struct{})
}

// --- HTTP plumbing ------------------------------------------------------------------

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, code, message string, details map[string]any) {
	if details == nil {
		details = map[string]any{}
	}
	writeJSON(w, status, map[string]any{"error": map[string]any{"code": code, "message": message, "details": details}})
}

// auth answers the person a request acts as, or writes a 401 and answers "".
func (f *Fake) auth(w http.ResponseWriter, r *http.Request) string {
	scheme, token, _ := strings.Cut(r.Header.Get("Authorization"), " ")
	if !strings.EqualFold(scheme, "Bearer") || token == "" {
		writeError(w, http.StatusUnauthorized, "unauthenticated", "Sign in again.", nil)
		return ""
	}
	if f.Secret == "" {
		return "tester"
	}
	sub, err := verifyJWT(token, f.Secret, f.Tenant+".leadtodeed.ai")
	if err != nil {
		writeError(w, http.StatusUnauthorized, "unauthenticated", "Sign in again.", nil)
		return ""
	}
	return sub
}

func verifyJWT(token, secret, audience string) (string, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return "", errors.New("not a JWT")
	}
	var header struct {
		Alg string `json:"alg"`
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil || json.Unmarshal(raw, &header) != nil || header.Alg != "HS256" {
		return "", errors.New("not HS256")
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(parts[0] + "." + parts[1]))
	if !hmac.Equal([]byte(base64.RawURLEncoding.EncodeToString(mac.Sum(nil))), []byte(parts[2])) {
		return "", errors.New("bad signature")
	}
	var claims struct {
		Aud any    `json:"aud"`
		Sub string `json:"sub"`
		Exp *int64 `json:"exp"`
	}
	if raw, err = base64.RawURLEncoding.DecodeString(parts[1]); err != nil || json.Unmarshal(raw, &claims) != nil {
		return "", errors.New("bad claims")
	}
	audOK := false
	switch a := claims.Aud.(type) {
	case string:
		audOK = a == audience
	case []any:
		for _, x := range a {
			audOK = audOK || x == audience
		}
	}
	switch {
	case !audOK:
		return "", errors.New("wrong aud")
	case claims.Sub == "":
		return "", errors.New("no sub")
	case claims.Exp == nil || time.Unix(*claims.Exp, 0).Before(time.Now()):
		return "", errors.New("expired or no exp")
	}
	return claims.Sub, nil
}

func (f *Fake) record(r *http.Request, sub string, body map[string]any) {
	f.requests = append(f.requests, Request{Method: r.Method, Path: r.URL.Path, Sub: sub, Body: body})
}

func readBody(r *http.Request) map[string]any {
	var body map[string]any
	_ = json.NewDecoder(r.Body).Decode(&body)
	if body == nil {
		body = map[string]any{}
	}
	return body
}

func str(body map[string]any, key string) string {
	s, _ := body[key].(string)
	return s
}

func (f *Fake) tenantOK(w http.ResponseWriter, tenant string) bool {
	if tenant != f.Tenant {
		writeError(w, http.StatusNotFound, "not_found", "Not found.", nil)
		return false
	}
	return true
}

var localIDRE = regexp.MustCompile(`^[A-Za-z0-9-]{1,64}$`)

func (f *Fake) cursor() string { return fmt.Sprintf("e%d.%d", f.epoch, f.seq) }

// --- the routes the bridge uses -------------------------------------------------------

func (f *Fake) GetMe(w http.ResponseWriter, r *http.Request) {
	sub := f.auth(w, r)
	if sub == "" {
		return
	}
	writeJSON(w, http.StatusOK, Me{Api: 1, Email: sub + "@example.com", Provider: "tenant:" + f.Tenant,
		Tenants: []MeTenant{{Id: f.Tenant, Name: f.Tenant, TenantName: f.Tenant, Username: sub,
			Sharing: Sharing{Starts: []StartNumber{}}}}})
}

func (f *Fake) Sync(w http.ResponseWriter, r *http.Request, tenant Tenant, params SyncParams) {
	if f.auth(w, r) == "" || !f.tenantOK(w, tenant) {
		return
	}
	f.mu.Lock()
	if params.Cursor == nil || *params.Cursor == "" {
		snap := SyncSnapshot{Cursor: f.cursor(), Snapshot: Snapshot{
			HasOlder: map[string]bool{}, Messages: []Message{}, Rosters: []Roster{}, Threads: []Thread{},
			Numbers: &[]Number{{Id: f.NumberID, Number: f.Number, Display: f.Number, Online: true}},
		}}
		for _, t := range f.threads {
			snap.Snapshot.Threads = append(snap.Snapshot.Threads, *t)
		}
		for _, list := range f.messages {
			for _, m := range list {
				snap.Snapshot.Messages = append(snap.Snapshot.Messages, *m)
			}
		}
		f.mu.Unlock()
		writeJSON(w, http.StatusOK, snap)
		return
	}
	var epoch int
	var after int64
	if _, err := fmt.Sscanf(*params.Cursor, "e%d.%d", &epoch, &after); err != nil || epoch != f.epoch {
		f.mu.Unlock()
		writeError(w, http.StatusGone, "resync", "Make the copy again.", map[string]any{"reason": "epoch"})
		return
	}
	limit := 200
	if params.Limit != nil && *params.Limit > 0 {
		limit = *params.Limit
	}
	wait := time.Duration(0)
	if params.Wait != nil {
		wait = time.Duration(*params.Wait) * time.Second
	}
	deadline := time.Now().Add(wait)
	for {
		var out []SyncChange
		for _, ch := range f.changes {
			if ch.Seq > after {
				out = append(out, ch)
			}
		}
		more := len(out) > limit
		if more {
			out = out[:limit]
		}
		if len(out) > 0 || time.Now().After(deadline) {
			next := after
			if len(out) > 0 {
				next = out[len(out)-1].Seq
			} else if f.seq > next {
				next = f.seq
			}
			resp := SyncChanges{Changes: out, Cursor: fmt.Sprintf("e%d.%d", f.epoch, next), More: more}
			if resp.Changes == nil {
				resp.Changes = []SyncChange{}
			}
			f.mu.Unlock()
			writeJSON(w, http.StatusOK, resp)
			return
		}
		changed := f.changed
		f.mu.Unlock()
		select {
		case <-changed:
		case <-time.After(time.Until(deadline)):
		case <-r.Context().Done():
			return
		}
		f.mu.Lock()
	}
}

func (f *Fake) GetThread(w http.ResponseWriter, r *http.Request, tenant Tenant, id ThreadId, params GetThreadParams) {
	if f.auth(w, r) == "" || !f.tenantOK(w, tenant) {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	t := f.threads[id]
	if t == nil {
		writeError(w, http.StatusNotFound, "not_found", "Not found.", nil)
		return
	}
	resp := map[string]any{"thread": t, "roster": nil}
	if ro := f.rosters[id]; ro != nil {
		resp["roster"] = ro
	}
	writeJSON(w, http.StatusOK, resp)
}

func (f *Fake) ListMessages(w http.ResponseWriter, r *http.Request, tenant Tenant, id ThreadId, params ListMessagesParams) {
	if f.auth(w, r) == "" || !f.tenantOK(w, tenant) {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.threads[id] == nil {
		writeError(w, http.StatusNotFound, "not_found", "Not found.", nil)
		return
	}
	limit := 50
	if params.Limit != nil && *params.Limit > 0 {
		limit = *params.Limit
	}
	var page []Message
	for _, m := range f.messages[id] {
		if params.Before != nil && m.Sort >= *params.Before {
			continue
		}
		page = append(page, *m)
	}
	older := false
	if len(page) > limit {
		page, older = page[len(page)-limit:], true
	}
	if page == nil {
		page = []Message{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"messages": page, "has_older": older, "has_newer": false})
}

func (f *Fake) SendMessage(w http.ResponseWriter, r *http.Request, tenant Tenant, id ThreadId, params SendMessageParams) {
	sub := f.auth(w, r)
	if sub == "" || !f.tenantOK(w, tenant) {
		return
	}
	body := readBody(r)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record(r, sub, body)
	if f.threads[id] == nil {
		writeError(w, http.StatusNotFound, "not_found", "Not found.", nil)
		return
	}
	localID := str(body, "local_id")
	if !localIDRE.MatchString(localID) {
		writeError(w, http.StatusBadRequest, "invalid", "local_id is required: up to 64 letters, digits and dashes, made on the device.", nil)
		return
	}
	for _, m := range f.messages[id] {
		if m.LocalId == localID {
			writeJSON(w, http.StatusOK, map[string]any{"message": m, "duplicate": true})
			return
		}
	}
	msg := Message{
		Id: fmt.Sprintf("pending-%d", f.nextID+1), LocalId: localID, Text: str(body, "text"),
		FromMe: true, State: MessageStateQueued, SentBy: &SentBy{Username: sub, Name: sub}, Signed: sub,
	}
	var file []byte
	if att, ok := body["attachment"].(map[string]any); ok {
		file = f.blobs[str(att, "sha256")]
		if file == nil {
			writeError(w, http.StatusBadRequest, "invalid", "attachment: no file uploaded under that hash.", nil)
			return
		}
		mimetype := firstNonEmpty(str(att, "mimetype"), "application/octet-stream")
		msg.Kind = kindOf(mimetype)
		msg.Media = &Media{Name: str(att, "filename"), Mimetype: mimetype, State: MediaStateStored, Size: int64(len(file))}
	}
	m := f.store(id, msg)
	if file != nil {
		f.files[m.Id] = file
	}
	placeholder := *m
	if f.AutoDeliver {
		f.deliver(id, m.Id)
	}
	writeJSON(w, http.StatusCreated, map[string]any{"message": placeholder})
}

// deliver is WhatsApp taking a send: the placeholder goes, the real message
// (WhatsApp's id, the same local_id) comes.
func (f *Fake) deliver(threadID int64, placeholderID string) {
	p := f.find(threadID, placeholderID)
	if p == nil {
		return
	}
	real := *p
	real.Id, real.State = "", MessageStateSent
	f.remove(threadID, placeholderID)
	stored := f.store(threadID, real)
	if file := f.files[placeholderID]; file != nil {
		f.files[stored.Id] = file
	}
}

// Deliver delivers a send by hand, for tests without AutoDeliver.
func (f *Fake) Deliver(threadID int64, placeholderID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deliver(threadID, placeholderID)
}

func (f *Fake) EditMessage(w http.ResponseWriter, r *http.Request, tenant Tenant, id ThreadId, msg MessageId, params EditMessageParams) {
	f.change(w, r, tenant, id, msg, func(m *Message, sub string, body map[string]any) {
		m.Text = str(body, "text")
		m.Edited = &Edited{At: f.now().UnixMilli(), By: &SentBy{Username: sub, Name: sub}}
	})
}

func (f *Fake) DeleteMessage(w http.ResponseWriter, r *http.Request, tenant Tenant, id ThreadId, msg MessageId, params DeleteMessageParams) {
	f.change(w, r, tenant, id, msg, func(m *Message, sub string, body map[string]any) {
		m.Deleted = &Deleted{At: f.now().UnixMilli(), By: &SentBy{Username: sub, Name: sub}, How: Sender, Who: sub}
	})
}

func (f *Fake) React(w http.ResponseWriter, r *http.Request, tenant Tenant, id ThreadId, msg MessageId, params ReactParams) {
	f.change(w, r, tenant, id, msg, func(m *Message, sub string, body map[string]any) {
		kept := []Reaction{}
		for _, re := range m.Reactions {
			if !(re.FromMe && re.SentBy == sub) {
				kept = append(kept, re)
			}
		}
		if emoji := str(body, "emoji"); emoji != "" {
			kept = append(kept, Reaction{Emoji: emoji, FromMe: true, SentBy: sub, Name: sub, Reactor: f.NumberID, Ts: f.now().UnixMilli()})
		}
		m.Reactions = kept
	})
}

// change applies a button to a message and answers it as it now is.
func (f *Fake) change(w http.ResponseWriter, r *http.Request, tenant Tenant, id ThreadId, msg MessageId, apply func(*Message, string, map[string]any)) {
	sub := f.auth(w, r)
	if sub == "" || !f.tenantOK(w, tenant) {
		return
	}
	body := readBody(r)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record(r, sub, body)
	m := f.find(id, msg)
	if m == nil {
		writeError(w, http.StatusNotFound, "not_found", "Not found.", nil)
		return
	}
	apply(m, sub, body)
	f.emitMessage(m)
	writeJSON(w, http.StatusOK, map[string]any{"message": m})
}

func (f *Fake) ReadThread(w http.ResponseWriter, r *http.Request, tenant Tenant, id ThreadId, params ReadThreadParams) {
	sub := f.auth(w, r)
	if sub == "" || !f.tenantOK(w, tenant) {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record(r, sub, readBody(r))
	if f.threads[id] == nil {
		writeError(w, http.StatusNotFound, "not_found", "Not found.", nil)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (f *Fake) Search(w http.ResponseWriter, r *http.Request, tenant Tenant, params SearchParams) {
	if f.auth(w, r) == "" || !f.tenantOK(w, tenant) {
		return
	}
	q := ""
	if params.Q != nil {
		q = *params.Q
	}
	digits := strings.Map(func(r rune) rune {
		if r >= '0' && r <= '9' {
			return r
		}
		return -1
	}, q)
	f.mu.Lock()
	defer f.mu.Unlock()
	chats := []int64{}
	for id, t := range f.threads {
		if params.NumberId != nil && *params.NumberId != "" && t.NumberId != *params.NumberId {
			continue
		}
		if digits != "" && strings.Contains(strings.TrimPrefix(t.Phone, "+"), digits) {
			chats = append(chats, id)
		}
	}
	sort.Slice(chats, func(i, j int) bool { return chats[i] < chats[j] })
	writeJSON(w, http.StatusOK, map[string]any{"chats": chats, "contacts": []any{}, "messages": []any{},
		"more": false, "short": false, "terms": []string{q}, "from_number_id": f.NumberID})
}

func (f *Fake) StartChat(w http.ResponseWriter, r *http.Request, tenant Tenant, params StartChatParams) {
	sub := f.auth(w, r)
	if sub == "" || !f.tenantOK(w, tenant) {
		return
	}
	body := readBody(r)
	f.mu.Lock()
	f.record(r, sub, body)
	localID := str(body, "local_id")
	if !localIDRE.MatchString(localID) {
		f.mu.Unlock()
		writeError(w, http.StatusBadRequest, "invalid", "local_id is required: up to 64 letters, digits and dashes, made on the device.", nil)
		return
	}
	phone := str(body, "phone")
	f.mu.Unlock()
	t := f.AddThread(Thread{Phone: phone, ChatId: strings.TrimPrefix(phone, "+") + "@c.us", ContactName: phone, NumberId: str(body, "number_id")})
	f.mu.Lock()
	defer f.mu.Unlock()
	m := f.store(t.Id, Message{LocalId: localID, Text: str(body, "text"), FromMe: true, SentBy: &SentBy{Username: sub, Name: sub}, Signed: sub})
	writeJSON(w, http.StatusCreated, map[string]any{"thread": f.threads[t.Id], "message": m})
}

func (f *Fake) GetMedia(w http.ResponseWriter, r *http.Request, tenant Tenant, id ThreadId, msg MessageId, params GetMediaParams) {
	if f.auth(w, r) == "" || !f.tenantOK(w, tenant) {
		return
	}
	f.mu.Lock()
	m := f.find(id, msg)
	data := f.files[msg]
	f.mu.Unlock()
	if m == nil || m.Media == nil || data == nil {
		writeError(w, http.StatusNotFound, "not_found", "Not found.", nil)
		return
	}
	sum := sha256.Sum256(data)
	w.Header().Set("Content-Type", m.Media.Mimetype)
	w.Header().Set("ETag", `"`+hex.EncodeToString(sum[:])+`"`)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (f *Fake) PutBlob(w http.ResponseWriter, r *http.Request, tenant Tenant, sha string, params PutBlobParams) {
	sub := f.auth(w, r)
	if sub == "" || !f.tenantOK(w, tenant) {
		return
	}
	data, err := io.ReadAll(r.Body)
	if err != nil || len(data) == 0 {
		writeError(w, http.StatusBadRequest, "invalid", "An empty file, or one that could not be read.", nil)
		return
	}
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != sha {
		writeError(w, http.StatusUnprocessableEntity, "hash_mismatch", "Those are not the bytes that hash names.", nil)
		return
	}
	mimetype := "application/octet-stream"
	if params.Mimetype != nil && *params.Mimetype != "" {
		mimetype = *params.Mimetype
	}
	f.mu.Lock()
	f.blobs[sha] = data
	f.record(r, sub, map[string]any{"sha256": sha, "size": len(data), "mimetype": mimetype})
	f.mu.Unlock()
	writeJSON(w, http.StatusCreated, map[string]any{"sha256": sha, "size": len(data), "mimetype": mimetype})
}

func (f *Fake) HeadBlob(w http.ResponseWriter, r *http.Request, tenant Tenant, sha string, params HeadBlobParams) {
	if f.auth(w, r) == "" || !f.tenantOK(w, tenant) {
		return
	}
	f.mu.Lock()
	data := f.blobs[sha]
	f.mu.Unlock()
	if data == nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(http.StatusOK)
}
