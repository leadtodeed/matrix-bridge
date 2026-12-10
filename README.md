<!--
SPDX-FileCopyrightText: 2026 LeadToDeed Ltd

SPDX-License-Identifier: Apache-2.0
-->

# matrix-bridge: the LeadToDeed WhatsApp inbox in Matrix

A [mautrix bridgev2](https://pkg.go.dev/maunium.net/go/mautrix/bridgev2) connector for the
LeadToDeed inbox (l2d/messages), which holds a team's WhatsApp conversations per number. One
Matrix room per conversation on the bridged numbers of a tenant; the rooms are shared, so
everybody invited sees the same one.

**Status:** v1.0.0 release candidate, grown from a proof of concept that ran on
[matrix-docker-ansible-deploy](https://github.com/spantaleev/matrix-docker-ansible-deploy). See
[CHANGELOG.md](CHANGELOG.md), [configuration](docs/configuration.md) and
[operations](docs/operations.md) (running it, signing in, secrets, metrics, limitations).

| In the inbox | In Matrix |
| --- | --- |
| a 1:1 chat / a group | a DM with the contact's ghost / a room with each member's ghost |
| the contact's messages | their ghost, `@l2d_p=3a447700900123:example.com` |
| the team's sends (inbox, apps, automations) | the sender's ghost ("Name (l2d)", or its `sender_names` name); a login's, and a `puppets` username's, as that Matrix user (double puppeting) |
| the phone's own sends | an "L2D phone" ghost |
| photos, videos, voice notes, documents | the file, with its caption; one the inbox is still fetching is a line (`[📷 photo] caption`) until the file replaces it |
| edits, reactions, "read" | edits, reactions, the contact's read receipt |
| deletes for everyone | the message struck through, "🗑 Deleted: …", as the inbox shows it to the team; or removed, with `deleted_messages: redact` |

From Matrix: text (with replies), files (images, video, audio, documents; the message text is
the caption), edits, deletes, reactions and read marks. Files are bridged up to `max_file_bytes`
(50 MiB) either way; a larger one stays a line, or is refused with a notice.

**Starting a chat**: `!l2d start-chat +447700900123` in a DM with the bridge bot (`@l2dbot`), or a
DM in Element with a contact's ghost. It goes from the login's number (`logins[].number`, else
the first of `numbers`); `!l2d start-chat wa-s2:+447700900123` picks another. Somebody the number already talks to gets their
conversation's room with its history; somebody new gets an empty room, and the first message
written there starts the WhatsApp chat, after which the room moves onto it.

**What is bridged**: of each of `numbers`, everything (`all: true`) or only its
`allowed_threads`, any 1:1 chat with one of its `test_numbers`, and any chat started from
Matrix (a conversation with a room stays bridged). Nothing on other numbers.

**When the inbox is away**: requests are tried again with backoff, honouring `Retry-After`; after
a gap in the feed the rooms are reconciled with each conversation's newest messages
([operations](docs/operations.md#when-the-inbox-is-away) says how far that reaches). Prometheus metrics with
`metrics.listen` ([operations](docs/operations.md#metrics-and-alerts)).

## The inbox's apps API: what bites

The bridge uses `/api/v1/tenants/{tenant}/…`: the `sync` feed (long poll, its cursor kept in the
bridge DB) and the conversation routes. Things that are not obvious from the routes:

- **The feed is state, not events.** A `message` change is the whole message as it is now; an
  edit, a reaction, a delete or "read" is the same message again. The bridge keeps what it last
  bridged (text, reactions, deleted, read) and turns the difference into Matrix events.
- **A send is a placeholder first** (`pending-…`), then WhatsApp's message under another id.
  Messages are keyed by their `local_id` when they have one, so both are one message; `pending-`
  rows and an agent's unsent `draft`s are skipped. Other messages are keyed by WhatsApp's id under
  their number (`wa-s1/<id>`): two numbers in one group see the same id.
- **`local_id` is at most 64 letters, digits and dashes.** A Matrix event id is not one; the
  bridge sends a hash of it, so a retried event is still one message.
- **`410` means resync**: the cursor cannot be read on from. The bridge takes a fresh cursor
  (from the first page of a snapshot) and reconciles its rooms with each conversation's newest
  messages, as the feed alone would miss what happened in between.
- **A file goes up first**, under the sha256 of its bytes (`PUT …/blobs/{sha256}`), and is then
  sent by name (`attachment`). A file from WhatsApp may still be on its way into the inbox
  (`media.state: fetching`); the message is upserted again when it is `stored`.
- **There is no empty conversation.** `POST …/chats` creates one by sending its first message.
- **Search matches digits anywhere in a number**; the bridge checks the thread's own number.

## Development

```sh
go test -tags goolm ./...        # against a fake inbox generated from its OpenAPI document
MATRIX_BRIDGE_TEST_DATABASE_URL=postgres://localhost/matrix_bridge_test?sslmode=disable \
  go test -tags goolm ./...      # also the database migration, on a throwaway database
go generate ./internal/fakel2d   # after replacing internal/fakel2d/l2d-openapi.json
./build.sh                       # the image, for this machine's platform
```

`internal/fakel2d` serves the routes the bridge uses from types generated by oapi-codegen; every
request and response in the tests is checked against the inbox's published document, so the
bridge, the fake and the contract cannot drift apart unnoticed.
