# MRHLG Swarm Resonance Engine (v0.4)
### 3×3 Dialectical Mosaic — Gemma 4 · Ollama Local · Rust + Python + Astro 6

> **One Human Gamer prompt → 9 concurrent AI responses** arranged in a
> Thesis / Synthesis / Antithesis dialectical grid, streaming in real-time.

![MRHLG_Swarm_Agents_Engine](./assets/MRHLG_Swarm_Agents_Engine.JPG)

---

## 1. Cognitive Philosophy

This system breaks the "single correct answer" illusion of conventional LLMs.
The Human Gamer acts as the final node of **attention and constructive interference**, receiving a geometric 3×3 matrix of orthogonal, concurrent perspectives:

| Row | Mode | Agents |
|---|---|---|
| **TESIS** (Expansión) | Build, imagine, architect | `F1A · Arquitecto`, `F1B · Pragmático`, `F1C · Explorador` |
| **SÍNTESIS** (Conexión) | Bridge, catalyze, orchestrate | `F2A · Traductor`, `F2B · Catalizador`, `F2C · Orquestador` |
| **ANTÍTESIS** (Restricción) | Critique, attack, question | `F3A · Crítico Socrático`, `F3B · Ciberseguro`, `F3C · Crítico Ontológico` |

When external JSON memory modules are provided, the backend loads them at startup and injects a rotating semantic anchor into each agent's system prompt. Without external modules, the swarm runs cleanly in autonomous mode.

---

## 2. Technical Architecture

```
Human Gamer → [Astro 6 UI :4321] ──WebSocket──► [Rust/Actix :8080  OR  Python Async :8080]
                                                            │
                                               Semaphore (1..9 concurrent)
                                                            │
                                     ┌──────────────────────┼──────────────────────┐
                                 F1A─┤                  F2A─┤                  F3A─┤
                                 F1B─┤                  F2B─┤                  F3B─┤
                                 F1C─┤                  F2C─┤                  F3C─┤
                                     └──────────────────────┴──────────────────────┘
                                                            │
                                                  [Ollama :11434]
                                                  gemma4:e4b + native thinking
                                                            │
                                       9 streaming responses ──► WebSocket ──► UI cells
```

**Stack:**
- **Inference:** Ollama local (`gemma4:e4b` default, selectable live from `/api/tags`, native `thinking` stream support)
- **Rust Backend:** Actix-Web 4 + Actix-WS 0.3 + Tokio async + shared `reqwest::Client` + `Semaphore`
- **Python Backend / CLI:** `ollama` (`AsyncClient` in `--serve` mode, `Client` + `ThreadPoolExecutor` in terminal mode) + `websockets>=14`
- **Frontend:** Astro 6 (static output, TypeScript-checked vanilla client, safe Markdown rendering, responsive 3×3 grid with aligned row rails)

---

## 3. Features (v0.4)

- **Live Model & Generation Controls:** Choose any local Ollama model, tune temperature, max words, toggle `Think` and `Memoria`, and track active synapse count.
- **Native Thinking Channel:** Streams `message.thinking` into a collapsible `Razonamiento` drawer per cell.
- **In-Flight Cancellation:** `⏹ Detener` button sends `{ "action": "cancel" }` to abort active Ollama streams immediately.
- **Dialectical Multi-Turn Loop:** Auto-seeds `F2B · Catalizador` (or any cell via `🔄`) into conversation history for iterative refinement.
- **Per-Cell Inspection & Safe Markdown:** Copy (`📋`), seed (`🔄`), or open an expanded modal (`⤢`) with XSS-escaped Markdown formatting.
- **Unified Export Schema:** Server auto-exports (`exports/mhlg_YYYYMMDD_HHMMSS_mmm.{json,md}`) plus independent `💾 JSON` / `📝 MD` browser downloads.

---

## 4. Repository Structure

```
.
├── Cargo.toml                  # Rust backend manifest (v0.4.0)
├── package.json                # Astro 6 scripts & check deps
├── astro.config.mjs            # Astro static output config
├── requirements.txt            # Python deps: ollama>=0.6.0, websockets>=14.0
├── SETUP.md                    # Full installation & configuration guide
├── ARCHITECTURE.md             # Protocol, concurrency & schema documentation
│
├── src/
│   ├── backend/
│   │   └── main.rs             # Rust WS server, Ollama client, export & unit tests
│   ├── components/
│   │   └── MosaicGrid.astro    # 3×3 UI grid, controls, modal, WS client & export
│   ├── layouts/
│   │   └── Layout.astro        # HTML shell, fonts, CSS tokens & Markdown styles
│   └── pages/
│       └── index.astro         # Root page
│
├── tests/
│   └── test_python_tools.py    # pytest unit tests for mhlg_cli.py and process.py
│
├── mhlg_cli.py                 # Python CLI (terminal + async --serve modes)
└── process.py                  # External JSON aggregator → mhlg_ollama_dataset.json
```

---

## 5. Quick Start

See **[SETUP.md](./SETUP.md)** for full prerequisites, environment variables, and external memory repository configuration.

```bash
# Terminal 1 — Ensure Ollama is running
ollama serve
ollama pull gemma4:e4b

# Terminal 2 — Rust backend (or use python mhlg_cli.py --serve)
cargo run --release -- --memory-dir /path/to/memory-repo
# → WebSocket ready at ws://127.0.0.1:8080/ws

# Terminal 3 — Astro frontend
npm install
npm run dev
# → UI at http://localhost:4321
```

**Python Terminal Mode:**

```bash
pip install -r requirements.txt
python mhlg_cli.py --repo-path /path/to/memory-repo
```

---

## 6. Memory Module Injection

Memory modules (`*.json`) live in an external repository and are pointed to via `--memory-dir` / `MHLG_MEMORY_DIR` (Rust) or `--repo-path` (Python). Project manifests (`package.json`, `package-lock.json`, `tsconfig.json`, etc.) are always ignored.

Supported JSON shapes:
- Top-level array of synapse objects
- Object containing `"games"`, `"modules"`, `"entries"`, `"synapses"`, or `"data"` arrays
- Single JSON object

---

## 7. Automated Tests & Checks

```bash
cargo test        # Rust backend unit tests
pytest -v         # Python CLI, processor & export tests
npm run check     # Astro + TypeScript validation
npm run build     # Production static build
```
