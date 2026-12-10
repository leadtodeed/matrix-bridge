// SPDX-FileCopyrightText: 2026 LeadToDeed Ltd
//
// SPDX-License-Identifier: Apache-2.0

package connector

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The shapes of l2d/messages' apps API (api_json.go there), as far as the
// bridge reads them.

type Thread struct {
	ID          int64   `json:"id"`
	NumberID    string  `json:"number_id"`
	ChatID      string  `json:"chat_id"`
	IsGroup     bool    `json:"is_group"`
	Title       string  `json:"title"`
	ContactName string  `json:"contact_name"`
	WAName      string  `json:"wa_name"`
	Phone       string  `json:"phone"`
	LeftAt      *string `json:"left_at"`
}

type Roster struct {
	ThreadID     int64         `json:"thread_id"`
	Participants []Participant `json:"participants"`
}

type Participant struct {
	WID         string `json:"wid"`
	Phone       string `json:"phone"`
	Title       string `json:"title"`
	Name        string `json:"name"`
	ContactName string `json:"contact_name"`
	IsAdmin     bool   `json:"is_admin"`
}

type Author struct {
	WID  string `json:"wid"`
	Name string `json:"name"`
}

type SentBy struct {
	Username string `json:"username"`
	Name     string `json:"name"`
}

type Reacted struct {
	Reactor string `json:"reactor"`
	Emoji   string `json:"emoji"`
	FromMe  bool   `json:"from_me"`
	SentBy  string `json:"sent_by"`
	Name    string `json:"name"`
	Ts      int64  `json:"ts"`
}

type Reply struct {
	To      string `json:"to"`
	Excerpt string `json:"excerpt"`
	Who     string `json:"who"`
}

type Media struct {
	// stored (GET …/media has it), fetching (not yet), failed.
	State      string `json:"state"`
	Name       string `json:"name"`
	Mimetype   string `json:"mimetype"`
	Size       int64  `json:"size"`
	DurationMS int64  `json:"duration_ms"`
}

// BlobRef is a file uploaded already, sent by name.
type BlobRef struct {
	SHA256   string `json:"sha256"`
	Filename string `json:"filename,omitempty"`
	Mimetype string `json:"mimetype,omitempty"`
}

type Deleted struct {
	At int64 `json:"at"`
	// sender (took it back) or admin (a group's admin did).
	How string `json:"how"`
}

type Edited struct {
	At int64 `json:"at"`
}

type Message struct {
	NumberID  string    `json:"number_id"`
	ID        string    `json:"id"`
	ThreadID  int64     `json:"thread_id"`
	LocalID   string    `json:"local_id"`
	Sort      string    `json:"sort"`
	Ts        int64     `json:"ts"`
	Kind      string    `json:"kind"`
	FromMe    bool      `json:"from_me"`
	Text      string    `json:"text"`
	Author    *Author   `json:"author"`
	SentBy    *SentBy   `json:"sent_by"`
	Signed    string    `json:"signed"`
	State     string    `json:"state"`
	Reply     *Reply    `json:"reply"`
	Media     *Media    `json:"media"`
	Notice    string    `json:"notice"`
	Reactions []Reacted `json:"reactions"`
	Edited    *Edited   `json:"edited"`
	Deleted   *Deleted  `json:"deleted"`
	// When the inbox stored it (later than ts when a phone was offline).
	CreatedAt time.Time `json:"created_at"`

	// The feed's place of the change this came in (0: not from the feed).
	seq int64
}

type Change struct {
	Seq      int64           `json:"seq"`
	Kind     string          `json:"kind"`
	Op       string          `json:"op"`
	Data     json.RawMessage `json:"data"`
	Key      json.RawMessage `json:"key"`
	ThreadID *int64          `json:"thread_id"`
}

type syncResponse struct {
	Cursor  string   `json:"cursor"`
	Changes []Change `json:"changes"`
	More    bool     `json:"more"`
}

// ErrResync is the feed's 410: the cursor cannot be read on from.
var ErrResync = errors.New("resync")

type apiError struct {
	Status     int
	Body       string
	RetryAfter time.Duration
	// The refresh of an app session was refused, not a request with it.
	refresh bool
}

func (e *apiError) Error() string { return fmt.Sprintf("HTTP %d: %s", e.Status, e.Body) }

// Session is one LeadToDeed app session: a short access token and the
// refresh token that replaces itself on every use. save is called with each
// rotated refresh token so a restart does not hold a dead one.
type Session struct {
	cfg  *Config
	http *http.Client
	// For files, which take longer than a request should.
	bulk    *http.Client
	version string

	// With cfg.JWT.Secret the session signs tenant tokens for this person
	// instead of refreshing an app session.
	username string
	email    string

	mu            sync.Mutex
	refreshToken  string
	accessToken   string
	accessExpires time.Time
	save          func(ctx context.Context, refreshToken string) error
}

func (s *Session) do(ctx context.Context, method, base, path string, body any, auth bool) (*http.Response, error) {
	var rd io.Reader
	contentType := ""
	switch b := body.(type) {
	case nil:
	case []byte: // a file
		rd, contentType = bytes.NewReader(b), "application/octet-stream"
	default:
		buf, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		rd, contentType = bytes.NewReader(buf), "application/json"
	}
	req, err := http.NewRequestWithContext(ctx, method, base+path, rd)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", s.userAgent())
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if auth {
		tok, err := s.access(ctx)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	return s.client(path).Do(req)
}

func (s *Session) client(path string) *http.Client {
	p, _, _ := strings.Cut(path, "?")
	if s.bulk != nil && (strings.Contains(p, "/blobs/") || strings.HasSuffix(p, "/media")) {
		return s.bulk
	}
	return s.http
}

func decode(resp *http.Response, into any) error {
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusGone {
		return ErrResync
	}
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		return &apiError{Status: resp.StatusCode, Body: string(b), RetryAfter: retryAfter(resp.Header)}
	}
	if into == nil || resp.StatusCode == http.StatusNoContent {
		return nil
	}
	if raw, ok := into.(*rawBody); ok {
		data, err := io.ReadAll(io.LimitReader(resp.Body, raw.max+1))
		if err != nil {
			return err
		}
		if int64(len(data)) > raw.max {
			return errTooLarge
		}
		raw.data = data
		return nil
	}
	if err := json.NewDecoder(resp.Body).Decode(into); err != nil {
		return &decodeError{err}
	}
	return nil
}

// decodeError is an answer that is not what the contract says: trying
// again would not change it.
type decodeError struct{ err error }

func (e *decodeError) Error() string { return "reading the answer: " + e.err.Error() }
func (e *decodeError) Unwrap() error { return e.err }

// rawBody takes an answer's bytes as they are, up to max.
type rawBody struct {
	max  int64
	data []byte
}

var errTooLarge = errors.New("the file is larger than the bridge takes (network.max_file_bytes)")

func (s *Session) access(ctx context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.accessToken != "" && time.Until(s.accessExpires) > 30*time.Second {
		return s.accessToken, nil
	}
	if s.cfg.JWT.Secret != "" {
		ttl := s.cfg.JWT.TTL
		if ttl <= 0 {
			ttl = time.Hour
		}
		s.accessToken, s.accessExpires = signTenantJWT(s.cfg.JWT.Secret, s.cfg.JWT.Audience, s.username, s.email, ttl), time.Now().Add(ttl)
		return s.accessToken, nil
	}
	// A refresh rotates the token: done on a context of its own, so a
	// shutdown cannot cut it between the rotation and saving the new one.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	resp, err := s.do(ctx, http.MethodPost, s.cfg.IdentityURL, "/v1/native/token", map[string]any{
		"grant_type":    "refresh_token",
		"client_id":     s.cfg.ClientID,
		"refresh_token": s.refreshToken,
		"device": map[string]string{
			"id": "matrix-bridge", "label": "Matrix bridge", "os": "Linux", "app_version": firstOf(s.version, "dev"),
		},
	}, false)
	if err != nil {
		return "", fmt.Errorf("refresh: %w", err)
	}
	var out struct {
		AccessToken  string `json:"access_token"`
		ExpiresIn    int    `json:"expires_in"`
		RefreshToken string `json:"refresh_token"`
	}
	if err = decode(resp, &out); err != nil {
		var ae *apiError
		if errors.As(err, &ae) {
			ae.refresh = true
		}
		return "", fmt.Errorf("refresh: %w", err)
	}
	s.accessToken, s.accessExpires = out.AccessToken, time.Now().Add(time.Duration(out.ExpiresIn)*time.Second)
	if out.RefreshToken != "" && out.RefreshToken != s.refreshToken {
		s.refreshToken = out.RefreshToken
		if s.save != nil {
			if err = s.save(ctx, out.RefreshToken); err != nil {
				return "", fmt.Errorf("saving the rotated refresh token: %w", err)
			}
		}
	}
	return s.accessToken, nil
}

func (s *Session) api(ctx context.Context, method, path string, body, into any) error {
	return s.call(ctx, method, "/api/v1/tenants/"+url.PathEscape(s.cfg.Tenant)+path, body, into)
}

// call is one request to the inbox, tried again in place when it failed
// for a passing reason and the wait is short. Every write the bridge makes
// is safe to repeat: a send carries its local_id, which the inbox takes
// once; an edit, reaction, delete or read sets a state. A 401 drops the
// access token and tries once more with a fresh one.
func (s *Session) call(ctx context.Context, method, path string, body, into any) error {
	var b backoff
	reauthed := false
	for attempt := 0; ; attempt++ {
		resp, err := s.do(ctx, method, s.cfg.MessagesURL, path, body, true)
		if err == nil {
			metricRequests.WithLabelValues(strconv.Itoa(resp.StatusCode)).Inc()
			err = decode(resp, into)
		} else if ctx.Err() == nil {
			metricRequests.WithLabelValues("network").Inc()
		}
		var ae *apiError
		switch {
		case err == nil || ctx.Err() != nil:
			return err
		case errors.As(err, &ae) && ae.Status == http.StatusUnauthorized && !ae.refresh && !reauthed:
			reauthed = true
			s.mu.Lock()
			s.accessToken = ""
			s.mu.Unlock()
			continue
		case !transient(err) || attempt >= inlineRetries:
			return err
		}
		wait := b.next(err)
		if wait > inlineWaitMax {
			return err
		}
		metricRetries.WithLabelValues(reason(err)).Inc()
		if !sleep(ctx, wait) {
			return ctx.Err()
		}
	}
}

func (s *Session) Me(ctx context.Context) (map[string]any, error) {
	var out map[string]any
	err := s.call(ctx, http.MethodGet, "/api/v1/me", nil, &out)
	return out, err
}

// Snapshot is a fresh place in the feed, with the first page of the
// snapshot it comes with: the most recent conversations and their newest
// messages when full, else as little as the inbox gives.
type Snapshot struct {
	Cursor   string
	Threads  []*Thread
	Messages []*Message
}

func (s *Session) Snapshot(ctx context.Context, full bool) (*Snapshot, error) {
	path := "/sync"
	if !full {
		path += "?limit=1&messages_per_thread=1"
	}
	var out struct {
		Cursor   string `json:"cursor"`
		Snapshot struct {
			Threads  []*Thread  `json:"threads"`
			Messages []*Message `json:"messages"`
		} `json:"snapshot"`
	}
	if err := s.api(ctx, http.MethodGet, path, nil, &out); err != nil {
		return nil, err
	}
	return &Snapshot{Cursor: out.Cursor, Threads: out.Snapshot.Threads, Messages: out.Snapshot.Messages}, nil
}

// Cursor is a fresh place in the feed.
func (s *Session) Cursor(ctx context.Context) (string, error) {
	snap, err := s.Snapshot(ctx, false)
	if err != nil {
		return "", err
	}
	return snap.Cursor, nil
}

func (s *Session) Changes(ctx context.Context, cursor string, wait int) (*syncResponse, error) {
	var out syncResponse
	q := url.Values{"cursor": {cursor}, "wait": {strconv.Itoa(wait)}}
	return &out, s.api(ctx, http.MethodGet, "/sync?"+q.Encode(), nil, &out)
}

func (s *Session) Thread(ctx context.Context, id int64) (*Thread, *Roster, error) {
	var out struct {
		Thread *Thread `json:"thread"`
		Roster *Roster `json:"roster"`
	}
	err := s.api(ctx, http.MethodGet, fmt.Sprintf("/threads/%d", id), nil, &out)
	return out.Thread, out.Roster, err
}

// Messages is a page of a conversation, oldest first: the newest when
// before is empty, else the ones before that sort.
func (s *Session) Messages(ctx context.Context, threadID int64, before string, limit int) ([]*Message, bool, error) {
	q := url.Values{"limit": {strconv.Itoa(limit)}}
	if before != "" {
		q.Set("before", before)
	}
	var out struct {
		Messages []*Message `json:"messages"`
		HasOlder bool       `json:"has_older"`
	}
	err := s.api(ctx, http.MethodGet, fmt.Sprintf("/threads/%d/messages?%s", threadID, q.Encode()), nil, &out)
	return out.Messages, out.HasOlder, err
}

func (s *Session) Send(ctx context.Context, threadID int64, localID, text, replyTo string, att *BlobRef) (*Message, error) {
	body := map[string]any{"local_id": localID, "text": text}
	if replyTo != "" {
		body["reply_to"] = replyTo
	}
	if att != nil {
		body["attachment"] = att
	}
	var out struct {
		Message *Message `json:"message"`
	}
	err := s.api(ctx, http.MethodPost, fmt.Sprintf("/threads/%d/messages", threadID), body, &out)
	return out.Message, err
}

func (s *Session) Edit(ctx context.Context, threadID int64, msgID, text string) error {
	return s.api(ctx, http.MethodPatch, fmt.Sprintf("/threads/%d/messages/%s", threadID, url.PathEscape(msgID)),
		map[string]string{"text": text}, nil)
}

func (s *Session) Delete(ctx context.Context, threadID int64, msgID string) error {
	return s.api(ctx, http.MethodDelete, fmt.Sprintf("/threads/%d/messages/%s", threadID, url.PathEscape(msgID)),
		map[string]string{"for": "everyone"}, nil)
}

func (s *Session) React(ctx context.Context, threadID int64, msgID, emoji string) error {
	return s.api(ctx, http.MethodPut, fmt.Sprintf("/threads/%d/messages/%s/reaction", threadID, url.PathEscape(msgID)),
		map[string]string{"emoji": emoji}, nil)
}

func (s *Session) Read(ctx context.Context, threadID int64) error {
	return s.api(ctx, http.MethodPost, fmt.Sprintf("/threads/%d/read", threadID), map[string]any{}, nil)
}

// Search is the box over the inbox list: the conversations whose name or
// number matches (digits match anywhere in a number), on one number.
func (s *Session) Search(ctx context.Context, q, numberID string) ([]int64, error) {
	var out struct {
		Chats []int64 `json:"chats"`
	}
	v := url.Values{"q": {q}, "number_id": {numberID}}
	err := s.api(ctx, http.MethodGet, "/search?"+v.Encode(), nil, &out)
	return out.Chats, err
}

// StartChat opens a conversation with somebody by sending its first
// message: there is no empty conversation in l2d/messages.
func (s *Session) StartChat(ctx context.Context, numberID, phone, localID, text string) (*Thread, *Message, error) {
	var out struct {
		Thread  *Thread  `json:"thread"`
		Message *Message `json:"message"`
	}
	err := s.api(ctx, http.MethodPost, "/chats", map[string]any{
		"local_id": localID, "number_id": numberID, "phone": phone, "text": text,
		// Required by the contract: who the new contact is, until they have a name.
		"name": phone,
	}, &out)
	if err == nil && out.Thread == nil {
		err = fmt.Errorf("the new chat came back without its conversation")
	}
	return out.Thread, out.Message, err
}

// Media is a message's stored file, at most max bytes.
func (s *Session) Media(ctx context.Context, threadID int64, msgID string, max int64) ([]byte, error) {
	out := &rawBody{max: max}
	err := s.api(ctx, http.MethodGet, fmt.Sprintf("/threads/%d/messages/%s/media", threadID, url.PathEscape(msgID)), nil, out)
	return out.data, err
}

// PutBlob uploads a file under the hash of its bytes, for a send to name.
// Uploading one the inbox holds already is no error.
func (s *Session) PutBlob(ctx context.Context, data []byte, filename, mimetype string) (*BlobRef, error) {
	sum := sha256.Sum256(data)
	ref := &BlobRef{SHA256: hex.EncodeToString(sum[:]), Filename: filename, Mimetype: mimetype}
	q := url.Values{"filename": {filename}, "mimetype": {mimetype}}
	return ref, s.api(ctx, http.MethodPut, "/blobs/"+ref.SHA256+"?"+q.Encode(), data, nil)
}

// userAgent is the configured one, else matrix-bridge/<version>. Cloudflare
// in front of the inbox refuses some library defaults.
func (s *Session) userAgent() string {
	if s.cfg.UserAgent != "" {
		return s.cfg.UserAgent
	}
	return "matrix-bridge/" + firstOf(s.version, "dev")
}
