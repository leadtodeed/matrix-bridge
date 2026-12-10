<!--
SPDX-FileCopyrightText: 2026 LeadToDeed Ltd

SPDX-License-Identifier: Apache-2.0
-->

# Changelog

All notable changes to this project are written down here. Versions follow
[Semantic Versioning](https://semver.org); each release's notes carry its image digest.

## v1.0.0-rc.1 (2026-12-10)

- Imported from the l2d-bridge proof of concept and relicensed under Apache-2.0.
- Own entry point instead of mautrix-go's mxmain, which linked a GPL-3.0 library: the binary
  is permissively licensed, needs no cgo, and images build for amd64 and arm64. Postgres is the
  only database. mxmain's flags still work (`-c/--config`, `-r`, `-g`, `-e`, `-n/--no-update`, `-v`).
- Tests against a fake L2D generated from the inbox's published OpenAPI document; every request
  and response in them is checked against that document. CI runs them on every push.
- Fixed: starting a chat sends the `name` the inbox's contract requires (the new contact's number).
- Several numbers per bridge: `numbers`, each with everything (`all: true`) or its allowed
  threads and test numbers. 0.x's `number_id`, `allowed_threads` and `test_numbers` are turned into
  a one-entry list on start. A login can name the number it starts chats from.
- WhatsApp's message ids are kept under their number (`wa-s1/<id>`), as two bridged numbers in one
  group see the same id. Messages bridged by 0.x are renumbered once, at the first start, as the
  first number's (`numbers[0]` must be the number 0.x bridged).
- Retries with backoff, honouring `Retry-After`; sign-in keeps trying while the inbox is away. After
  a 410 or a failed lookup the rooms are reconciled with the inbox instead of skipping the gap.
- Prometheus metrics (`metrics.listen`).
- The config is checked at start (tenant, inbox URL, numbers).
- Files both ways: photos, videos, voice notes and documents from WhatsApp are fetched from the
  inbox and posted as files (one the inbox is still fetching becomes the file when it has it);
  files from Matrix are uploaded to the inbox and sent, their text as the caption. Up to
  `max_file_bytes`. Fixed: a file's name is the inbox's `media.name` (0.x read a field that does
  not exist).
- Deleted messages stay in the room, struck through, as the inbox shows them to the team;
  `deleted_messages: redact` removes them as 0.x did.
- A teammate who is one of the logins is posted as their Matrix user by every login, so several
  logins on one feed agree on who sent what.
- `user_agent` defaults to `matrix-bridge/<version>` (0.x's example value is replaced), and the
  app session's device reports the bridge's version.
- A login's state follows its session after sign-in too: `BAD_CREDENTIALS` when the inbox refuses
  it, `TRANSIENT_DISCONNECT` while the inbox does not answer.
- Rooms are no longer emptied of other logins' people, the invite_users and the team's ghosts on
  each resync; the relay from `default_relays` is set on every room, so invite_users can write.
- Documentation: [configuration](docs/configuration.md) and [operations](docs/operations.md)
  (running it, signing in, secrets and their rotation, metrics and alerts, upgrading, limitations).
- Releases: images for amd64 and arm64 on `ghcr.io/leadtodeed/matrix-bridge`, signed keyless with
  cosign; each release's notes carry the image digest.
