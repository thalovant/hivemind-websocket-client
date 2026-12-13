# Maintenance Report — hivemind-websocket-client

## 2026-12-13: Thalovant build `1.2.12a1+thalovant.1`

- **Why:** a Thalovant board plays a reply's TTS WAV from the first Noise chunk, and the hub sent 65000-byte chunks. After an idle connection that chunk takes about 3 TCP round trips.
- **What:** tag `1.2.12a1` (the version in the hub's base image) plus upstream PR JarbasHiveMind/hivemind-websocket-client#333. `NoiseTransport.send_message` now sends a multi-frame BINARY message in chunks of 8192 bytes, then doubling up to 65000. JSON messages are unchanged. `HiveMindHTTPClient` keeps full chunks. `version.py` adds `VERSION_LOCAL = "thalovant.1"`.
- **Measured** (shaped loopback, `tc netem`, real Noise, idle connection first, 4 s WAV, playback from 0.125 s of audio):
  - RTT 40 ms, 20 Mbit/s: playback can start at 23.6 ms instead of 112.5 ms.
  - RTT 100 ms, 5 Mbit/s: 64.0 ms instead of 299.0 ms, with no gap.
  - A lone 8192-byte first chunk followed by full chunks ran dry for 70.7 ms on the slower link.
- **Verification:** `pytest tests --ignore=tests/e2e`: 1110 passed, 4 skipped.
- **Transparency Report:** AI model Claude Opus 5.5 (`claude-opus-5-5`) in Claude Code. Actions: wrote the change, its tests and the benchmark; opened draft #333; built this branch. Oversight: the owner asked for a smaller first chunk; no human has reviewed the code.

## 2026-03-23 (3)

- **AI Model**: Claude Opus 4.6
- **Actions Taken**:
  - Added `trusted_keys` (alias→pubkey dict) to `NodeIdentity` with add/remove/is_trusted/get_alias methods
  - Added `_is_source_trusted` helper, trust-gated `handle_propagate` and `handle_intercom`
  - Added `public_key`/`trusted` fields to `NodeInfo`, `mark_trusted_nodes`/`is_peer_trusted` to `HiveMapper`
  - Updated `docs/identity.md`, `FAQ.md`, `AUDIT.md`
- **Oversight**: Human review pending before push

## 2026-03-23 (2)

- **AI Model**: Claude Opus 4.6
- **Actions Taken**:
  - Implemented `CascadeAggregator` class in `protocol.py` — timer-based response collector with early resolution via `expected_responses`
  - Added `cascade_timeout`, `cascade_select_callback`, `hive_mapper` fields to `HiveMindSlaveProtocol`
  - Rewrote `handle_cascade` to buffer responses in aggregator instead of immediate dispatch
  - Added 6 unit tests for `CascadeAggregator` and 4 for `handle_cascade` integration
  - Updated `docs/message_types.md`, `FAQ.md`, `AUDIT.md`
- **Oversight**: Human review pending before push

## 2026-03-23 (1)

- **AI Model**: Claude Opus 4.6
- **Actions Taken**:
  - Added `on_query` decorator to `decorators.py`
  - Fixed duplicate `route` kwarg bug in `HiveMessage.deserialize()`
  - Added unit tests for `handle_query`/`handle_cascade` and `on_query` decorator
  - Updated `docs/message_types.md`, `docs/api.md`
  - Created `FAQ.md`, `MAINTENANCE_REPORT.md`, `AUDIT.md`
- **Oversight**: Human review pending before push
