// SPDX-FileCopyrightText: 2026 LeadToDeed Ltd
//
// SPDX-License-Identifier: Apache-2.0

package connector

import (
	"context"
	"errors"
	"fmt"
	"html"
	"net/http"
	"strings"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// Files both ways. From WhatsApp: a file the inbox holds (media.state
// stored) is fetched from it and uploaded to Matrix; one it is still
// fetching is posted as a line ("[📷 photo] caption") and becomes the file,
// by an edit, once the inbox has it. To WhatsApp: the file is downloaded
// from Matrix, uploaded to the inbox under the hash of its bytes and sent
// by name.

const defaultMaxFileBytes = 50 << 20

func (c *Client) maxFileBytes() int64 {
	if n := c.cfg().MaxFileBytes; n > 0 {
		return n
	}
	return defaultMaxFileBytes
}

// storedFile is whether a message has a file the inbox can hand over.
func storedFile(m *Message) bool {
	return m.Media != nil && m.Media.State == "stored" && m.Deleted == nil
}

func msgTypeFor(kind, mimetype string) event.MessageType {
	switch {
	case kind == "image" || kind == "sticker" || strings.HasPrefix(mimetype, "image/"):
		return event.MsgImage
	case kind == "video" || strings.HasPrefix(mimetype, "video/"):
		return event.MsgVideo
	case kind == "audio" || kind == "ptt" || strings.HasPrefix(mimetype, "audio/"):
		return event.MsgAudio
	}
	return event.MsgFile
}

func fileName(m *Message) string {
	if m.Media.Name != "" {
		return m.Media.Name
	}
	ext := ""
	if _, sub, ok := strings.Cut(m.Media.Mimetype, "/"); ok {
		ext = "." + strings.SplitN(sub, ";", 2)[0]
	}
	return firstOf(m.Kind, "file") + ext
}

// mediaContent is a message with its file in Matrix: the file's name, and
// the message's text as the caption (MSC2530).
func mediaContent(m *Message, url id.ContentURIString, file *event.EncryptedFileInfo) *event.MessageEventContent {
	name := fileName(m)
	content := &event.MessageEventContent{
		MsgType:  msgTypeFor(m.Kind, m.Media.Mimetype),
		Body:     firstOf(m.Text, name),
		FileName: name,
		Info:     &event.FileInfo{MimeType: m.Media.Mimetype, Size: int(m.Media.Size)},
	}
	if file != nil {
		f := *file
		f.URL = url
		content.File = &f
	} else {
		content.URL = url
	}
	if content.MsgType == event.MsgAudio && m.Media.DurationMS > 0 {
		content.Info.Duration = int(m.Media.DurationMS)
		content.MSC1767Audio = &event.MSC1767Audio{Duration: int(m.Media.DurationMS)}
	}
	if m.Kind == "ptt" {
		content.MSC3245Voice = &event.MSC3245Voice{}
	}
	return content
}

// attachFile fetches a message's file from the inbox and puts it in the
// room, making the part that message's file. When it cannot, the part
// stays the line saying what the file was.
func (c *Client) attachFile(ctx context.Context, uploader bridgev2.MatrixAPI, room id.RoomID, m *Message, part *bridgev2.ConvertedMessagePart) {
	meta := part.DBMetadata.(*MessageMetadata)
	if meta.MediaURL == "" {
		if err := c.uploadFile(ctx, uploader, room, m, meta); err != nil {
			// When it may still come, the message's next change tries again.
			meta.MediaFailed = permanent(err)
			c.log().Warn().Err(err).Str("l2d_message_id", m.ID).Bool("for_good", meta.MediaFailed).Msg("The file stays a line")
			return
		}
	}
	part.Content = mediaContent(m, meta.MediaURL, meta.MediaFile)
}

func (c *Client) uploadFile(ctx context.Context, uploader bridgev2.MatrixAPI, room id.RoomID, m *Message, meta *MessageMetadata) error {
	if m.Media.Size > c.maxFileBytes() {
		return errTooLarge
	}
	data, err := c.api().Media(ctx, m.ThreadID, m.ID, c.maxFileBytes())
	if err != nil {
		return fmt.Errorf("fetching the file: %w", err)
	}
	if m.Media.Size == 0 {
		m.Media.Size = int64(len(data))
	}
	url, file, err := uploader.UploadMedia(ctx, room, data, fileName(m), m.Media.Mimetype)
	if err != nil {
		return fmt.Errorf("uploading the file to Matrix: %w", err)
	}
	meta.MediaURL, meta.MediaFile = url, file
	return nil
}

// sendFile is a Matrix file sent to WhatsApp: its text is the caption
// when it is not just the file's name.
func (c *Client) sendFile(ctx context.Context, msg *bridgev2.MatrixMessage, tid int64, localID, replyTo string) (*Message, *MessageMetadata, error) {
	ct := msg.Content
	if ct.Info != nil && int64(ct.Info.Size) > c.maxFileBytes() {
		return nil, nil, errTooLarge
	}
	uri := ct.URL
	if ct.File != nil {
		uri = ct.File.URL
	}
	data, err := c.download(ctx, uri, ct.File)
	if err != nil {
		return nil, nil, fmt.Errorf("downloading the file from Matrix: %w", err)
	}
	if int64(len(data)) > c.maxFileBytes() {
		return nil, nil, errTooLarge
	}
	name := firstOf(ct.FileName, ct.Body, "file")
	caption := ""
	if ct.FileName != "" && ct.Body != ct.FileName {
		caption = ct.Body
	}
	mimetype := ""
	if ct.Info != nil {
		mimetype = ct.Info.MimeType
	}
	if mimetype == "" {
		mimetype = http.DetectContentType(data)
	}
	ref, err := c.api().PutBlob(ctx, data, name, mimetype)
	var ae *apiError
	if errors.As(err, &ae) && ae.Status == http.StatusRequestEntityTooLarge {
		return nil, nil, fmt.Errorf("the file is larger than the inbox takes")
	} else if err != nil {
		return nil, nil, fmt.Errorf("uploading the file to the inbox: %w", err)
	}
	sent, err := c.api().Send(ctx, tid, localID, caption, replyTo, ref)
	if err != nil {
		return nil, nil, err
	}
	return sent, &MessageMetadata{Text: caption, MediaURL: uri, MediaFile: ct.File}, nil
}

// deletedContent is how a message deleted for everyone stays in the room
// (network.deleted_messages: mark): what it said, struck through, as the
// inbox shows it to the team.
func deletedContent(m *Message) *event.MessageEventContent {
	what := m.Text
	if m.Media != nil {
		what = strings.TrimSpace("[" + firstOf(kindLabel[m.Kind], "file") + ": " + fileName(m) + "] " + m.Text)
	}
	who := "Deleted"
	if m.Deleted != nil && m.Deleted.How == "admin" {
		who = "Deleted by a group admin"
	}
	if what == "" {
		return &event.MessageEventContent{MsgType: event.MsgNotice, Body: "🗑 " + who}
	}
	return &event.MessageEventContent{
		MsgType:       event.MsgNotice,
		Body:          "🗑 " + who + ": " + what,
		Format:        event.FormatHTML,
		FormattedBody: "🗑 <em>" + who + "</em>: <del>" + html.EscapeString(what) + "</del>",
	}
}
