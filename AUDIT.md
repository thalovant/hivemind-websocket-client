# Audit — hivemind-websocket-client

## Known Issues

### Thalovant build: a large binary message takes 3 more frames
`NoiseTransport.send_message` (`noise.py`) ramps a multi-frame BINARY message from 8192 bytes (`FIRST_CHUNK_SIZE`) to 65000. A 345 KiB TTS WAV goes in 8 Noise messages instead of 6: 3 more websocket frames and 51 more bytes of AEAD tags. Tested in `tests/test_noise_chunking.py`, `TestSmallFirstChunk`. A hub's HTTP transport, if it uses `send_message` for an HTTP client, gets the same ramp (one more queued frame each); only the HTTP *client* passes `first_chunk_size=CHUNK_SIZE`.

### CASCADE aggregator uses wall-clock timer
`CascadeAggregator` (`protocol.py:21`) uses `threading.Timer` which is subject to GIL and scheduling jitter. For production use with sub-second timeouts, consider an event-loop-based approach.

### PING payloads do not yet include public keys
`_handle_ping` (`protocol.py:397`) sends responsive PINGs without `public_key` in the payload (marked TODO). Until this is implemented, `HiveMapper.mark_trusted_nodes` cannot match discovered peers to trusted keys automatically — trust must be established out-of-band.

### Protocol coverage is 46%
`protocol.py` has 46% test coverage. Handlers without unit tests: `handle_handshake`, `handle_bus`, `handle_broadcast`, `handle_intercom`, `handle_propagate` (trust-gated BUS path), `bind`.
