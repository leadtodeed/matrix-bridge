<!--
SPDX-FileCopyrightText: 2026 LeadToDeed Ltd

SPDX-License-Identifier: Apache-2.0
-->

# matrix-bridge: the LeadToDeed WhatsApp inbox in Matrix

A [mautrix bridgev2](https://pkg.go.dev/maunium.net/go/mautrix/bridgev2) connector for the
LeadToDeed inbox (l2d/messages), which holds a team's WhatsApp conversations per number. One
Matrix room per conversation on one number of a tenant; the rooms are shared, so everybody
invited sees the same one.

**Status:** pre-1.0, imported from a proof of concept that ran on
[matrix-docker-ansible-deploy](https://github.com/spantaleev/matrix-docker-ansible-deploy).
v1.0.0 adds media both ways, several numbers per bridge, reconciliation, metrics and tests;
see [CHANGELOG.md](CHANGELOG.md).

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

**When the inbox is away**: requests that fail for a passing reason (no answer, 429, 5xx) are
tried again with backoff, honouring `Retry-After`; sign-in keeps trying until the inbox answers
and stops only when it refuses the session. If the feed cannot be read on afterwards (410), or a
change could not be looked up, every room is reconciled with its conversation's newest messages:
what is new is posted, and edits, reactions and deletes made in the gap are applied.

**Metrics**: with `metrics.listen` set, Prometheus metrics at `/metrics`:
`matrix_bridge_session_up`, `matrix_bridge_feed_last_read_timestamp_seconds`,
`matrix_bridge_resyncs_total`, `matrix_bridge_messages_total` (by number and outcome),
`matrix_bridge_api_requests_total` and `matrix_bridge_api_retries_total`. Worth alerting on:
`matrix_bridge_session_up == 0`, and `time() - matrix_bridge_feed_last_read_timestamp_seconds > 120`
(the feed is a 25-second long poll, so a healthy bridge reads it at least that often).

## The inbox's apps API: what bites

The bridge uses `/api/v1/tenants/{tenant}/…`: the `sync` feed (long poll, its cursor kept in the
bridge DB) and the conversation routes. Things that are not obvious from the routes:

- **The feed is state, not events.** A `message` change is the whole message as it is now; an
  edit, a reaction, a delete or "read" is the same message again. The bridge keeps what it last
  bridged (text, reactions, deleted, read) and turns the difference into Matrix events.
- **A send is a placeholder first** (`pending-…`), then WhatsApp's message under another id.
  Messages are keyed by their `local_id` when they have one, so both are one message; `pending-`
  rows and an agent's unsent `draft`s are skipped.
- **`local_id` is at most 64 letters, digits and dashes.** A Matrix event id is not one; the
  bridge sends a hash of it, so a retried event is still one message.
- **`410` means resync**: the cursor cannot be read on from. The bridge takes a fresh cursor
  (from the first page of a snapshot) and goes on, so changes in between are not seen.
- **There is no empty conversation.** `POST …/chats` creates one by sending its first message.
- **Search matches digits anywhere in a number**; the bridge checks the thread's own number.

## Signing in

Two ways, per bridge:

**A tenant JWT** (`network.jwt`), when the inbox accepts the tenant's shared HS256 secret: each
login signs its own short tokens, `aud` the tenant's audience and `sub` its `username` (sends are
signed with it in the inbox), plus `email`. No refresh token, nothing to sign in to:

```yaml
jwt: {secret: "<the tenant's secret>", audience: acme.example.com, ttl: 1h}
logins:
  - {mxid: "@alice:example.com", username: alice, email: alice@example.com}
```

**An app session**, otherwise. The bridge holds a session of the inbox's mobile app, from identity's native (PKCE) sign-in:
a short-lived access token and a refresh token that is replaced on every use; the bridge keeps
the latest in its database. `tools/l2d-signin.py` gets the first one:

```sh
export L2D_IDENTITY_URL=https://id.example.com L2D_MESSAGES_URL=https://messages.example.com \
       L2D_CLIENT_ID=<the app's native client id>
python3 tools/l2d-signin.py start alice@example.com   # open the link, sign in
python3 tools/l2d-signin.py finish 'https://id.example.com/auth/native/callback/…?code=…&state=…'  # within 60 s
python3 tools/l2d-signin.py handoff                   # after deploying: the bridge owns it now
```

The link needs the email (`login_hint`), as the app asks for it first. After `handoff` the helper
refuses to refresh: a rotated-away refresh token used again ends the whole session. The session
is listed on the person's account as "Matrix bridge" and can be revoked there.

**Relay and puppets.** A Matrix user without a session (`invite_users`) is invited into every room
and writes through a login named in `bridge.relay.default_relays`, without a name prefix: in
Matrix it is theirs, in the inbox it is signed by the login's person. Listing their inbox
username under `puppets` also posts what they wrote in the inbox as their Matrix user.

## Building and deploying

```sh
ARCH=arm64 ./build.sh ubuntu@matrix.example.com ~/.ssh/id_ed25519   # one platform, `docker load`ed on the host
just run-tags setup-l2d-bridge,start
```

With matrix-docker-ansible-deploy, a role (`matrix-bridge-l2d-messages`, in the proof of
concept's fork) writes the config, the appservice registration and the systemd unit. Hooking it into Synapse, Postgres and the service manager is done from the
inventory (what `group_vars` does for an upstream bridge):

```yaml
matrix_bridge_l2d_messages_enabled: true
matrix_appservice_double_puppet_enabled: true
matrix_bridge_l2d_messages_relay_default_relays: ["l2d:alice"]
matrix_bridge_l2d_messages_network_config:   # pkg/connector/example-config.yaml
  messages_url: https://messages.example.com
  identity_url: https://id.example.com
  client_id: <the app's native client id>   # or jwt: {secret, audience, ttl} and no refresh_token
  tenant: acme
  numbers:
    - {id: wa-s1, allowed_threads: [101, 102], test_numbers: ["+447700900123"]}
    - {id: wa-s2, all: true}
  logins:
    - mxid: "@alice:example.com"
      username: alice
      email: alice@example.com
      refresh_token: "{{ (lookup('ansible.builtin.file', playbook_dir ~ '/inventory/l2d-native/session.json') | from_json).refresh_token }}"
  invite_users: ["@bob:example.com"]
  puppets:
    - {mxid: "@bob:example.com", username: bob@example.com}
  sender_names: {autoreply: Auto-reply}
  space_name: "Acme · +447700900123"

matrix_synapse_container_extra_arguments:
  - "--mount type=bind,src={{ matrix_bridge_l2d_messages_config_path }}/registration.yaml,dst=/matrix-l2d-bridge-registration.yaml,ro"
matrix_synapse_app_service_config_files: [/matrix-l2d-bridge-registration.yaml]
postgres_managed_databases_additional:
  - {name: "{{ matrix_bridge_l2d_messages_database_name }}", username: "{{ matrix_bridge_l2d_messages_database_username }}", password: "{{ matrix_bridge_l2d_messages_database_password }}"}
devture_systemd_service_manager_services_list_additional:
  - {name: matrix-l2d-bridge.service, priority: 2200, groups: [matrix, bridges, l2d-bridge]}
```

Logs: `journalctl -fu matrix-l2d-bridge` on the host.
