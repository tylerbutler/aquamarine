# aquamarine changelog

## v0.2.0 - 2026-12-03

### Changed

- Upgrade the Collie WebSocket client dependency to 4.1 or later in the 4.x series. Keep disconnects in-band so the socket actor can reconnect.

### Fixed

- Adapt the Phoenix codec to the current Roost frame API while preserving reply payloads. Malformed reply envelopes now return DecodeFailed instead of JoinRejected.
