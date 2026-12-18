# Architecture — MRHLG Swarm Resonance Engine (v0.4)

---

## Overview

The system provides **two interchangeable backends** for the same Astro 6 frontend.
Both listen at `ws://127.0.0.1:8080/ws` (configurable), expose `/health` and `/models`, enforce strict Origin/CORS checks, and speak the identical WebSocket v0.4 protocol.

```
                    ┌──────────────────────────────────────┐
                    │            HUMAN GAMER               │
                    │  types prompt + generation controls  │
                    └──────────────────┬───────────────────┘
                                       │ WebSocket
                                       ▼
                    ┌──────────────────────────────────────┐
                    │   ASTRO 6 FRONTEND  :4321            │
                    │   src/components/MosaicGrid.astro    │
                    │   • 3×3 grid + aligned row rails     │
                    │   • Model/temp/words/think/memory    │
                    │   • Cancel, modal zoom, safe MD      │
                    │   • Multi-turn dialectical history   │
                    └──────────────────┬───────────────────┘
                                       │ ws://127.0.0.1:8080/ws
                   ┌───────────────────┴────────────────────┐
                   │                                        │
         ┌─────────▼──────────┐                  ┌──────────▼─────────┐
         │  RUST BACKEND      │      ─ OR ─      │  PYTHON BACKEND    │
         │  cargo run         │                  │  mhlg_cli.py       │
         │  --release         │                  │  --serve           │
         │  Actix-WS + Tokio  │                  │  websockets+Async  │
         └─────────┬──────────┘                  └──────────┬─────────┘
                   │                                        │
                   └───────────────────┬────────────────────┘
                                       │ HTTP POST /api/chat (NDJSON stream)
                                       │ HTTP GET  /api/tags (model discovery)
                                       ▼
                    ┌──────────────────────────────────────┐
                    │   OLLAMA  :11434                     │
                    │   gemma4:e4b (or selected model)     │
                    │   native `thinking` + `content`      │
                    └──────────────────────────────────────┘
```

---

## Wire Protocol (v0.4)

### Client → Server

1. **Prompt (backwards compatible with `{"prompt": "..."}`):**
```json
{
  "action": "prompt",
  "prompt": "¿Cómo diseñarías un sistema de morfogénesis distribuida?",
  "model": "gemma4:e4b",
  "temperature": 0.85,
  "max_words": 200,
  "think": true,
  "use_memory": true,
  "history": [
    { "role": "user", "content": "..." },
    { "role": "assistant", "content": "..." }
  ]
}
```

2. **Cancel active swarm:**
```json
{ "action": "cancel" }
```

3. **Refresh metadata / local models:**
```json
{ "action": "models" }
```

### Server → Client

1. **Metadata handshake (sent on connect and on `action: "models"`):**
```json
{
  "type": "meta",
  "backend": "rust_backend",
  "version": "0.4.0",
  "default_model": "gemma4:e4b",
  "memory_entries": 0,
  "max_parallel": 9,
  "models": ["gemma4:e4b"]
}
```

2. **Cell stream packets (`done: true` guaranteed emitted exactly once per `cell_id` per run):**
```json
{ "cell_id": 4, "token": "", "done": false, "thinking": "Analizando..." }
{ "cell_id": 4, "token": "Híbrido ", "done": false }
{ "cell_id": 4, "token": "", "done": true }
```

Optional flags on terminal packets:
- `"error": true` — HTTP failure, stream error, or Ollama JSON `"error"` field.
- `"cancelled": true` — Run aborted via `{ "action": "cancel" }`, superseded by a new prompt, or client disconnect.

---

## 3×3 Canonical Agent Matrix

```
          Col A                      Col B                    Col C
    ┌──────────────────────────┬────────────────────────┬──────────────────────────┐
TESIS │ F1A · Arquitecto (0)     │ F1B · Pragmático (1)   │ F1C · Explorador (2)     │
    ├──────────────────────────┼────────────────────────┼──────────────────────────┤
SÍNT. │ F2A · Traductor (3)      │ F2B · Catalizador (4)  │ F2C · Orquestador (5)    │
    ├──────────────────────────┼────────────────────────┼──────────────────────────┤
ANTÍ. │ F3A · Crítico Socrát.(6) │ F3B · Ciberseguro (7)  │ F3C · Crítico Ontológ.(8)│
    └──────────────────────────┴────────────────────────┴──────────────────────────┘
```

---

## Rust Backend (`src/backend/main.rs` — v0.4.0)

### Concurrency & Lifecycle

- **Shared `AppState`:**
  - `http_client: reqwest::Client` (single pooled client: 10 s connect timeout, 600 s request timeout)
  - `semaphore: Arc<tokio::sync::Semaphore>` (limits concurrent Ollama calls via `MHLG_MAX_PARALLEL`, 1..=9)
  - `entries: Arc<Vec<Value>>` (loaded once at startup from `MHLG_MEMORY_DIR`)
  - `request_count: AtomicUsize` (lock-free prime-step `13` context rotation)
- **WebSocket Loop (`tokio::select! { biased; }`):**
  - Tracks one `active_cancel: Option<watch::Sender<bool>>` per connection.
  - A new prompt or `"cancel"` immediately signals the prior task to abort before spawning a new inference.
  - Disconnecting fires cancellation so Ollama work stops immediately.
- **Safety & Reliability:**
  - `truncate_utf8()` slices on Unicode scalar boundaries (no byte-index panics).
  - `emit_done_once()` prevents duplicate `done: true` frames.
  - Checks `resp.status().is_success()` and NDJSON `error` fields, propagating errors directly to the affected cell.

---

## Python Backend & CLI (`mhlg_cli.py` — v0.4.0)

- **Terminal Mode:** Uses `ollama.Client` + `ThreadPoolExecutor(max_workers=max_parallel)`, maintains multi-turn `shared_history` (last 6 messages), supports commands `exit | load | clear | history | reset`, and samples memory from RAM without re-reading disk.
- **Server Mode (`--serve`):** Migrated from daemon threads to pure `asyncio` with `ollama.AsyncClient`, `asyncio.Semaphore(max_parallel)`, per-connection `active_task` cancellation, `asyncio.Lock` around `websocket.send`, and `websockets` v14+ `process_request` for `/health`, `/models`, and Origin validation.

---

## Security & Origin Validation

- Both servers validate the `Origin` header on HTTP (`/health`, `/models`, `OPTIONS`) and WebSocket `/ws` handshakes against `MHLG_ALLOWED_ORIGIN` (default: `http://localhost:4321,http://127.0.0.1:4321`).
- Unauthorized browser origins receive `403 Forbidden`; CORS never returns `Access-Control-Allow-Origin: *` by default.

---

## Memory Modules (External Repository)

Both backends and `process.py` ignore project configuration files (`package.json`, `package-lock.json`, `tsconfig.json`, `jsconfig.json`, `composer.json`, `.eslintrc.json`). Point to the external memory repository via:
- Rust: `--memory-dir <path>` or `MHLG_MEMORY_DIR`
- Python: `--repo-path <path>` or `MHLG_MEMORY_DIR`

When no external `*.json` modules are present, agents operate cleanly in autonomous mode.

---

## Unified Export Schema (`exports/mhlg_YYYYMMDD_HHMMSS_mmm.{json,md}`)

All 4 sources (`rust_backend`, `mhlg_cli`, `serve`, `browser`) generate UTC millisecond-precision filenames and identical JSON/Markdown schemas:

```json
{
  "timestamp": "2026-12-18T09:30:45.123Z",
  "model": "gemma4:e4b",
  "source": "rust_backend",
  "prompt": "user prompt text",
  "agents": [
    {
      "cell_id": 0,
      "label": "F1A · Arquitecto",
      "row": "TESIS",
      "directive": "...",
      "response": "...",
      "thinking": "...",
      "error": false
    }
  ]
}
```

---

## File Map

```
.
├── .gitignore
├── Cargo.toml
├── package.json
├── astro.config.mjs
├── requirements.txt
├── SETUP.md
├── README.md
├── ARCHITECTURE.md
├── mhlg_cli.py
├── process.py
├── src/
│   ├── backend/main.rs
│   ├── components/MosaicGrid.astro
│   ├── layouts/Layout.astro
│   └── pages/index.astro
└── tests/
    └── test_python_tools.py
```
