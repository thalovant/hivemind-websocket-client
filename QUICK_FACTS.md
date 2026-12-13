# Quick Facts — hivemind-websocket-client (Thalovant build)

| Field | Value |
| --- | --- |
| Package | `hivemind-bus-client` (module `hivemind_bus_client`) |
| Version (this branch) | `1.2.12a1+thalovant.1` (`hivemind_bus_client/version.py`, `VERSION_LOCAL`) |
| Base | upstream tag `1.2.12a1`, the version in `smartgic/hivemind-listener:alpha-20261029` |
| Change | upstream PR JarbasHiveMind/hivemind-websocket-client#333: binary Noise chunks start at `FIRST_CHUNK_SIZE` (8192) and double to `CHUNK_SIZE` (65000) |
| Consumer | thalovant/hivemind-runtime-image `wheels/` and `private-wheels.txt` |
| Tests | `tests/test_noise_chunking.py` (`TestSmallFirstChunk`), `tests/test_http_client_noise_transport.py` |
