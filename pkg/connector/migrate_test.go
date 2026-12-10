// SPDX-FileCopyrightText: 2026 LeadToDeed Ltd
//
// SPDX-License-Identifier: Apache-2.0

package connector

import (
	"context"
	"os"
	"testing"

	_ "github.com/lib/pq"
	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
)

// TestNumberMessageIDs runs the 0.x message id migration on bridgev2's own
// schema. It needs an empty Postgres database:
// MATRIX_BRIDGE_TEST_DATABASE_URL=postgres://localhost/matrix_bridge_test?sslmode=disable
func TestNumberMessageIDs(t *testing.T) {
	uri := os.Getenv("MATRIX_BRIDGE_TEST_DATABASE_URL")
	if uri == "" {
		if os.Getenv("CI") != "" {
			t.Fatal("CI gives this test a database; MATRIX_BRIDGE_TEST_DATABASE_URL is not set")
		}
		t.Skip("MATRIX_BRIDGE_TEST_DATABASE_URL is not set")
	}
	ctx := context.Background()
	raw, err := dbutil.NewWithDialect(uri, "postgres")
	if err != nil {
		t.Fatal(err)
	}
	conn := &Connector{Cfg: Config{Numbers: []NumberConfig{{ID: "wa-s2"}, {ID: "wa-s5"}}}}
	db := database.New("", conn.GetDBMetaTypes(), raw)
	if err = db.Upgrade(ctx); err != nil {
		t.Fatal(err)
	}
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, q, args...); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, table := range []string{"reaction", "message", "backfill_task", "portal", "ghost", "user_login", `"user"`} {
		exec("DELETE FROM " + table)
	}
	exec(`DELETE FROM kv_store WHERE key = 'l2d_message_ids_numbered'`)
	exec(`INSERT INTO "user" (bridge_id, mxid, management_room, access_token) VALUES ('', '@alice:example.com', NULL, NULL)`)
	exec(`INSERT INTO user_login (bridge_id, user_mxid, id, remote_name, space_room, metadata) VALUES ('', '@alice:example.com', 'l2d:alice', '', NULL, '{}')`)
	exec(`INSERT INTO portal (bridge_id, id, receiver, mxid, other_user_id, name, topic, avatar_id, avatar_hash, avatar_mxc, name_set, avatar_set, topic_set, name_is_custom, in_space, room_type, metadata)
		VALUES ('', '1887', '', '!room:example.com', NULL, '', '', '', '', '', false, false, false, false, false, '', '{}')`)
	exec(`INSERT INTO ghost (bridge_id, id, name, avatar_id, avatar_hash, avatar_mxc, name_set, avatar_set, contact_info_set, is_bot, identifiers, metadata)
		VALUES ('', 'p:447700900001', '', '', '', '', false, false, false, false, '[]', '{}')`)
	insert := func(id, mxid string, replyTo any) {
		exec(`INSERT INTO message (bridge_id, id, part_id, mxid, room_id, room_receiver, sender_id, sender_mxid, timestamp, edit_count, reply_to_id, metadata)
			VALUES ('', $1, '', $2, '1887', '', 'p:447700900001', '', 0, 0, $3, '{}')`, id, mxid, replyTo)
	}
	insert("false_447700900001@c.us_AAA", "$a", nil)
	insert("l:from-matrix", "$b", "false_447700900001@c.us_AAA")
	insert("wa-s2/true_447700900001@c.us_BBB", "$c", nil)
	exec(`INSERT INTO reaction (bridge_id, message_id, message_part_id, sender_id, sender_mxid, emoji_id, room_id, room_receiver, mxid, timestamp, emoji, metadata)
		VALUES ('', 'false_447700900001@c.us_AAA', '', 'p:447700900001', '', '', '1887', '', '$r', 0, '👍', '{}')`)

	conn.br = &bridgev2.Bridge{DB: db, Log: zerolog.Nop()}
	for range 2 { // the second run finds it done
		if err = conn.numberMessageIDs(ctx); err != nil {
			t.Fatal(err)
		}
	}
	want := map[string]string{
		"$a": "wa-s2/false_447700900001@c.us_AAA",
		"$b": "l:from-matrix",
		"$c": "wa-s2/true_447700900001@c.us_BBB",
	}
	for mxid, id := range want {
		var got string
		if err = db.QueryRow(ctx, `SELECT id FROM message WHERE mxid = $1`, mxid).Scan(&got); err != nil || got != id {
			t.Fatalf("%s: got %q (%v), want %q", mxid, got, err, id)
		}
	}
	var reply, reacted string
	_ = db.QueryRow(ctx, `SELECT reply_to_id FROM message WHERE mxid = '$b'`).Scan(&reply)
	_ = db.QueryRow(ctx, `SELECT message_id FROM reaction WHERE mxid = '$r'`).Scan(&reacted)
	if reply != want["$a"] || reacted != want["$a"] {
		t.Fatalf("reply %q and reaction %q must follow the message", reply, reacted)
	}
	if got := db.KV.Get(ctx, "l2d_message_ids_numbered"); got != "wa-s2" {
		t.Fatalf("done marker: %q", got)
	}
}
