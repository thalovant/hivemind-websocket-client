# Maintenance Report

## 2026-12-15: Thalovant build 1.3.1a1+thalovant.1

- **Why:** the hub image (thalovant/hivemind-runtime-image) moves to base `smartgic/hivemind-listener:alpha-20261212`,
  which carries hivemind-bus-client 1.3.1a1. The earlier build, 1.2.12a1+thalovant.1, was on the 1.2.12a1 base.
- **What:** upstream tag `1.3.1a1` plus JarbasHiveMind/hivemind-websocket-client#333 (cherry-picked, applied without
  conflict): binary Noise chunks start at `FIRST_CHUNK_SIZE` (8192) and double to `CHUNK_SIZE` (65000).
  `hivemind_bus_client/version.py` adds `VERSION_LOCAL = "thalovant.1"`; `QUICK_FACTS.md` and `SUGGESTIONS.md` are new.
- **Checked:** `tests/test_noise_chunking.py` and `tests/test_http_client_noise_transport.py`.

### Transparency Report

- **AI Model**: Claude Sonnet 5.5 (`claude-sonnet-5-5`) in Claude Code.
- **Actions Taken**: rebased the #333 commit onto 1.3.1a1, edited `version.py`, wrote the notes above, built the wheel.
- **Oversight**: done for the owner's request of 2026-12-15 to rebuild the hub image; no human code review of this fork build yet.
