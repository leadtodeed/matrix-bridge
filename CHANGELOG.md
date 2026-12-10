<!--
SPDX-FileCopyrightText: 2026 LeadToDeed Ltd

SPDX-License-Identifier: Apache-2.0
-->

# Changelog

All notable changes to this project are written down here. Versions follow
[Semantic Versioning](https://semver.org); each release's notes carry its image digest.

## Unreleased

- Imported from the l2d-bridge proof of concept and relicensed under Apache-2.0.
- Own entry point instead of mautrix-go's mxmain, which linked a GPL-3.0 library: the binary
  is permissively licensed, needs no cgo, and images build for amd64 and arm64. Postgres is the
  only database. mxmain's flags still work (`-c/--config`, `-r`, `-g`, `-e`, `-n/--no-update`, `-v`).
- Tests against a fake L2D generated from the inbox's published OpenAPI document; every request
  and response in them is checked against that document. CI runs them on every push.
- Fixed: starting a chat sends the `name` the inbox's contract requires (the new contact's number).
