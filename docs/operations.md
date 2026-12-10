<!--
SPDX-FileCopyrightText: 2026 LeadToDeed Ltd

SPDX-License-Identifier: Apache-2.0
-->

# Operations

## Running it

Images are published for `linux/amd64` and `linux/arm64` as `ghcr.io/leadtodeed/matrix-bridge:<version>`
and signed keyless with [cosign](https://docs.sigstore.dev/) by the release workflow. Each
release's notes carry the image digest; pin that, and verify it:

```sh
cosign verify ghcr.io/leadtodeed/matrix-bridge@sha256:<digest> \
  --certificate-identity "https://github.com/leadtodeed/matrix-bridge/.github/workflows/release.yml@refs/tags/v<version>" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

The image runs as `65534:65534` with its working directory `/data`:

```sh
docker run --rm -v /srv/matrix-bridge:/data ghcr.io/leadtodeed/matrix-bridge:<version> -e -c /data/config.yaml  # example config
# edit /data/config.yaml: homeserver, appservice, database, network
docker run --rm -v /srv/matrix-bridge:/data ghcr.io/leadtodeed/matrix-bridge:<version> -g -c /data/config.yaml -r /data/registration.yaml
# give registration.yaml to the homeserver (Synapse: app_service_config_files), then:
docker run -d --name matrix-bridge -v /srv/matrix-bridge:/data ghcr.io/leadtodeed/matrix-bridge:<version> -c /data/config.yaml
```

To build one yourself: `./build.sh` (the host's platform, loaded into the local Docker), or
`./build.sh ubuntu@matrix.example.com ~/.ssh/id_ed25519` to load it on a host. With
[matrix-docker-ansible-deploy](https://github.com/spantaleev/matrix-docker-ansible-deploy), a role
writes the config, the registration and the systemd unit; the playbook fork this bridge started in
has one (`matrix-bridge-l2d-messages`), wired up from the inventory: the bridge's registration
mounted into Synapse, a managed Postgres database, and the systemd service.

## Signing in

A login acts in the inbox as one person of the tenant, in one of two ways.

**A tenant JWT** (`network.jwt`), when the inbox accepts the tenant's shared HS256 secret. Each
login signs its own short tokens: `aud` the tenant's audience, `sub` its `username` (sends are
signed with it in the inbox), `email`, `exp` after `jwt.ttl`. Nothing to sign in to, nothing that
expires on its own.

**An app session**, otherwise: a session of the inbox's mobile app, from identity's native (PKCE)
sign-in, an access token and a refresh token that is replaced on every use.
`tools/l2d-signin.py` gets the first one:

```sh
export L2D_IDENTITY_URL=https://id.example.com L2D_MESSAGES_URL=https://messages.example.com \
       L2D_CLIENT_ID=<the app's native client id>
python3 tools/l2d-signin.py start alice@example.com   # open the link, sign in
python3 tools/l2d-signin.py finish 'https://id.example.com/auth/native/callback/…?code=…&state=…'  # within 60 s
python3 tools/l2d-signin.py handoff                   # after deploying: the bridge owns it now
```

Put the refresh token in `logins[].refresh_token` and start the bridge; from then on the bridge
keeps the rotated token in its database. After `handoff` the helper refuses to refresh: a refresh
token used again after it was rotated ends the whole session. The session is listed on the
person's account as "Matrix bridge" and can be revoked there.

If the inbox refuses a session (401/403, or a refused refresh), at sign-in or later, the login
goes to `BAD_CREDENTIALS` and stops; it needs a new session (or the right secret) and a restart.
Anything else (no answer, 429, 5xx) is waited out with backoff, the login reported
`TRANSIENT_DISCONNECT` while it lasts and `CONNECTED` once the inbox answers again.

## Secrets

| What | Where | Who holds it can |
| --- | --- | --- |
| `network.jwt.secret` | the config | act as anybody of the tenant in the inbox |
| a login's refresh token | the bridge's database (`user_login.metadata`), seeded from the config | act as that person until the session is revoked |
| `appservice.as_token`, `hs_token` | the config and the registration | act as the bridge on the homeserver, and as the homeserver to the bridge |
| `database.uri` | the config | read every bridged message and the refresh tokens |

Keep the config readable by the bridge only, and the database as private as the inbox's. A
refresh token in the config is only needed until the login exists; remove it after the first start.

**Rotating the tenant secret** without a moment of refused tokens needs an inbox that accepts two
secrets for a tenant at once: give the inbox the new secret first and keep the old; put the new
one in `network.jwt.secret` and restart the bridge; then take the old one off the inbox once the
bridge's tokens signed with it have expired (`jwt.ttl`).

## Metrics and alerts

With `metrics.listen` (say `127.0.0.1:8001`), Prometheus metrics at `/metrics`:

| Metric | Labels | Meaning |
| --- | --- | --- |
| `matrix_bridge_session_up` | `login` | 1 while the login's session works; 0 while the inbox refuses it or does not answer |
| `matrix_bridge_feed_last_read_timestamp_seconds` | `login` | When the login last read the feed |
| `matrix_bridge_resyncs_total` | `login`, `reason` | Reconciles: `resync` (the feed answered 410), `lookup` (a change's conversation could not be read) |
| `matrix_bridge_messages_total` | `number`, `outcome` | Message changes on the feed: `bridged`, `filtered` (not a bridged conversation), `dropped` (could not be looked up; a reconcile follows) |
| `matrix_bridge_api_requests_total` | `code` | Requests to the inbox by HTTP status, `network` for no answer |
| `matrix_bridge_api_retries_total` | `reason` | Requests tried again, by what the failed try got |

Worth alerting on:

```yaml
groups:
  - name: matrix-bridge
    rules:
      - alert: MatrixBridgeSessionDown
        expr: matrix_bridge_session_up == 0
        for: 5m
      - alert: MatrixBridgeFeedStale   # the feed is a 25 s long poll
        expr: time() - matrix_bridge_feed_last_read_timestamp_seconds > 120
      - alert: MatrixBridgeDroppingChanges
        expr: increase(matrix_bridge_messages_total{outcome="dropped"}[15m]) > 0
      - alert: MatrixBridgeResyncing
        expr: increase(matrix_bridge_resyncs_total[1h]) > 3
```

The bridge also reports each login's state to the homeserver's bridge status (`CONNECTED`,
`TRANSIENT_DISCONNECT` while the inbox does not answer, `BAD_CREDENTIALS`), and logs as configured
in `logging`.

## When the inbox is away

Requests that fail for a passing reason are tried again in place a few times with jittered
backoff, honouring `Retry-After`; a longer wait is the feed loop's, which backs off up to five
minutes (or a `Retry-After` up to fifteen). Every write is safe to repeat: a send carries its
`local_id`, which the inbox takes once.

If the feed cannot be read on afterwards (410: the inbox rebuilt it, or the cursor is too old),
the bridge takes a fresh cursor and reconciles its rooms from the time of its last cursor. For
each room it reads the conversation's newest messages (`backfill_limit`, at least 50): what
reached the inbox in the gap is posted, and every message the room has is brought up to date
(edits, reactions added or taken off, deletes, read). A bridged conversation that began in the
gap gets its room from the snapshot the fresh cursor comes with (the most recent conversations).
The same happens after a change whose conversation could not be looked up. A room that cannot
be read is tried again with backoff; one whose conversation is gone, or no longer readable by
the login, is left. A reconcile not finished survives a restart.

How far it reaches: the newest `backfill_limit` (at least 50) messages of a conversation, and a
gap's last day. Older changes than that are not brought over.

## Upgrading from 0.x

- The database is the same (`megabridge/l2d-bridge` stays its owner).
- `network.number_id`, `allowed_threads` and `test_numbers` become `numbers` (see
  [configuration](configuration.md#numbers)).
- At the first start, WhatsApp message ids are renumbered under their number (`wa-s1/<id>`), in
  one transaction, as the first number's: `numbers[0]` must be the number 0.x bridged. Take a
  database dump first; going back to 0.x afterwards needs it.
- A message deleted for everyone now stays, marked; `deleted_messages: redact` keeps 0.x's way.

## Limitations

- **Postgres only**; one bridge process per database.
- **Logins come from the config**, not from a login flow in Matrix.
- **Not bridged from WhatsApp as such**: stickers arrive as images; locations, contacts, polls
  and calls arrive as a line saying what they were. Mentions are plain text.
- **Not sent from Matrix**: locations, stickers, polls; a chat started from Matrix must begin
  with text. Typing and presence are not bridged either way.
- **Replies** to a message sent from Matrix or the apps may arrive without the reply link (WhatsApp
  names the reply's target by its own id; the bridge keys those messages by their `local_id`).
- **Read receipts**: the contact's "read" in 1:1 chats only; Matrix read marks mark the
  conversation read in the inbox.
- **Each login reads the feed**: N logins are N long polls, and the same change is handled N
  times. It is posted once, and a login behind the others does not undo newer state (each
  message keeps the feed's place of the last change applied to it).
- **Edits and deletes from the inbox** are made as the message's original sender, as Matrix
  only honours those: for a message sent from Matrix by somebody without double puppeting (a
  relay user, say), the inbox's edit or delete mark cannot be shown.
- **Group members** who leave a WhatsApp group stay in its room; rooms are never emptied of
  people the bridge did not put there.
- **End-to-bridge encryption** (`encryption`) is bridgev2's and is not tested with this bridge.
