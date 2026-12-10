<!--
SPDX-FileCopyrightText: 2026 LeadToDeed Ltd

SPDX-License-Identifier: Apache-2.0
-->

# Configuration

The bridge reads one YAML file (`-c config.yaml`). `matrix-bridge -e -c config.yaml` writes a
complete example: mautrix bridgev2's own sections (`bridge`, `database`, `homeserver`,
`appservice`, `matrix`, `backfill`, `double_puppet`, `encryption`, `logging`, …, documented
inline) and this bridge's `network` section, below. On every start the file is upgraded to the
current shape and written back, unless `-n`/`--no-update` is given (then only in memory). The
config is checked before the bridge connects to anything; a problem stops it with what is wrong.

## `network`

| Key | Default | Meaning |
| --- | --- | --- |
| `messages_url` | (required) | The inbox, without `/api/v1`: `https://messages.example.com`. |
| `tenant` | (required) | The tenant whose inbox is bridged. |
| `numbers` | (one required) | The tenant's numbers that are bridged, below. The first is where chats started from Matrix go, unless a login names its own. |
| `jwt.secret` | empty | The tenant's HS256 secret. Set, every login signs its own short tokens and needs no app session. See [operations](operations.md#signing-in). |
| `jwt.audience` | | `{tenant}.<platform domain>`, the `aud` the inbox expects. |
| `jwt.ttl` | `1h` | How long each signed token lives. |
| `identity_url` | | The identity service app sessions come from (without `jwt.secret`). |
| `client_id` | | The native (PKCE) client the app session was signed in with; refreshes must name it. |
| `user_agent` | `matrix-bridge/<version>` | Sent with every request. Cloudflare in front of the inbox refuses some library defaults. |
| `logins` | | Matrix users who act in the inbox as themselves, below. |
| `invite_users` | `[]` | Matrix users invited into every room, writing through the relay login (`bridge.relay.default_relays`). |
| `puppets` | `[]` | `{mxid, username}`: an inbox username whose inbox messages are posted as that Matrix user (double puppeting), though they have no session here. |
| `sender_names` | `{}` | Display names for the number's other senders (automations, bots), by inbox username; anybody else is `<name> (l2d)`. |
| `space_name` | bridgev2's | The name of each login's space of bridged rooms. |
| `backfill_limit` | `50` | Messages copied into a room when it is created (at most 200, what the inbox gives at once); also the depth of a reconcile (at least 50). |
| `deleted_messages` | `mark` | A message deleted for everyone: `mark` keeps it, struck through ("🗑 Deleted: …"), as the inbox shows it to the team; `redact` removes it from the room. |
| `max_file_bytes` | `52428800` | The largest file bridged either way. A larger one from WhatsApp stays a line naming it; from Matrix it is refused with a notice. |
| `metrics.listen` | empty | `host:port` for Prometheus metrics at `/metrics`; empty serves none. No authentication: bind it to localhost or a private network. |

### `numbers`

```yaml
numbers:
  - id: wa-s1                       # the number's session id in the inbox
    allowed_threads: [101, 102]     # these conversations,
    test_numbers: ["+447700900123"] # any 1:1 chat with one of these,
  - id: wa-s2
    all: true                       # or everything on the number
```

A conversation is bridged when its number is listed and either `all` is set, or it is one of
`allowed_threads`, or a 1:1 chat with one of `test_numbers`, or it already has a room (a chat
started from Matrix stays bridged). Nothing on a number that is not listed reaches Matrix.

0.x's `number_id`, `allowed_threads` and `test_numbers` are turned into a one-entry `numbers`
list on start.

### `logins`

```yaml
logins:
  - mxid: "@alice:example.com"
    username: alice              # the inbox username: what the inbox signs sends with
    email: alice@example.com
    refresh_token: ""            # an app session's first refresh token, without jwt.secret
    number: wa-s2                # where alice's new chats go; empty is the first number
```

Each login follows the tenant's feed as that person, so it sees what they may see, and what they
send from Matrix is theirs in the inbox. A login is made the first time the bridge starts with it
in the config. To remove one, take it out of the config and `!l2d logout l2d:alice` in a DM with
the bridge bot; while it is in the config, a restart makes it again. `refresh_token` only seeds a new login: the bridge keeps each rotated token in its
database after that.

## The bridgev2 sections that matter here

- `bridge.relay`: with `enabled: true`, the first of `default_relays` (say `l2d:alice`) is set as
  every room's relay, so `invite_users` write through alice's login.
- `double_puppet`: with the homeserver's appservice double puppeting, a login's own messages from
  the inbox or the apps appear as their Matrix user instead of a ghost.
- `bridge.permissions`: who may use the bridge. Logins come from the config, so `user` is enough
  for people who only chat in the rooms.
- `database`: Postgres only (`type: postgres`).
- `backfill.enabled: true` for history when a room is made (`backfill_limit` messages).
