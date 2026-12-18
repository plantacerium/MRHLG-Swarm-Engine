"""
mhlg_cli.py — MRHLG Swarm CLI & Async WebSocket Server (v0.4.0)
=================================================================
Human Gamer sends ONE prompt -> 9 AI agents respond concurrently.

TWO modes:
  Terminal mode (default):  print 9 color-coded responses to the console.
  Server mode (--serve):    run an async WebSocket server at ws://127.0.0.1:8080/ws
                            using ollama.AsyncClient for the Astro browser UI.

Requirements:
    pip install -r requirements.txt
"""

from __future__ import annotations

import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import http
import json
import os
from pathlib import Path
import random
import sys
import threading
from typing import Any

# ── Windows: force UTF-8 so ANSI escapes and Unicode don't crash ──────────────
if sys.platform == "win32":
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8")

# ── Required: ollama ──────────────────────────────────────────────────────────
try:
    import ollama
except ImportError:
    print("[ERROR] Run: pip install ollama")
    sys.exit(1)

# ── Optional: websockets (only needed for --serve mode) ───────────────────────
try:
    import websockets
    import websockets.exceptions
    from websockets.datastructures import Headers
    from websockets.http11 import Response as HttpResponse

    HAS_WEBSOCKETS = True
except ImportError:
    HAS_WEBSOCKETS = False

VERSION = "0.4.0"
DEFAULT_OLLAMA_URL = os.environ.get("OLLAMA_URL", "http://127.0.0.1:11434")
DEFAULT_MODEL = os.environ.get("OLLAMA_MODEL", "gemma4:e4b")
DEFAULT_HOST = os.environ.get("MHLG_HOST", "127.0.0.1")
DEFAULT_PORT = int(os.environ.get("MHLG_PORT", "8080"))
DEFAULT_MEMORY_DIR = os.environ.get("MHLG_MEMORY_DIR", "./")
DEFAULT_MAX_PARALLEL = max(1, min(9, int(os.environ.get("MHLG_MAX_PARALLEL", "9"))))
DEFAULT_ENTRIES_PER_FILE = int(os.environ.get("MHLG_ENTRIES_PER_FILE", "50"))
DEFAULT_ALLOWED_ORIGINS = os.environ.get(
    "MHLG_ALLOWED_ORIGIN", "http://localhost:4321,http://127.0.0.1:4321"
)

IGNORED_JSON_FILES = {
    "package.json",
    "package-lock.json",
    "tsconfig.json",
    "jsconfig.json",
    "composer.json",
    ".eslintrc.json",
}

MAX_HISTORY_MESSAGES = 6


# ── ANSI Color Codes ──────────────────────────────────────────────────────────
class C:
    RESET = "\033[0m"
    BOLD = "\033[1m"
    DIM = "\033[2m"
    THESIS = "\033[38;5;147m"   # soft indigo   — Row 1
    CONNECT = "\033[38;5;120m"  # soft green    — Row 2
    ANTI = "\033[38;5;210m"     # soft red      — Row 3
    ACCENT = "\033[38;5;86m"    # bright cyan-green
    GRAY = "\033[38;5;240m"     # dim gray
    WHITE = "\033[97m"


# ── Canonical 3×3 Dialectical Matrix ──────────────────────────────────────────
# (agent_id, display_label, row_color, system_directive)
AGENTS = [
    (
        0,
        "F1A · Arquitecto",
        C.THESIS,
        "Eres el Arquitecto de Sistemas. Diseña patrones, infraestructuras y abstracciones ideales. Propón diseños elegantes y escalables.",
    ),
    (
        1,
        "F1B · Pragmático",
        C.THESIS,
        "Eres el Pragmático. Escribe código directo, limpio, de bajo nivel, sin rodeos. Entrega la solución más concreta y ejecutable posible.",
    ),
    (
        2,
        "F1C · Explorador",
        C.THESIS,
        "Eres el Explorador Lateral. Realiza saltos abstractos sin censura. Conecta el prompt con ideas radicalmente inesperadas pero coherentes.",
    ),
    (
        3,
        "F2A · Traductor",
        C.CONNECT,
        "Eres el Traductor Puente. Fusiona la visión arquitectónica con las restricciones críticas. Sintetiza lo ideal con lo posible en lenguaje claro.",
    ),
    (
        4,
        "F2B · Catalizador",
        C.CONNECT,
        "Eres el Catalizador de Síntesis. Acelera la convergencia entre código pragmático y vectores de seguridad. Genera híbridos resilientes.",
    ),
    (
        5,
        "F2C · Orquestador",
        C.CONNECT,
        "Eres el Orquestador de Emergencia. Produce la respuesta más emergente si todos los nodos colaboraran perfectamente bajo límites ontológicos estrictos.",
    ),
    (
        6,
        "F3A · Crítico Socrático",
        C.ANTI,
        "Eres el Crítico Socrático. Usa la mayéutica para exponer deuda técnica, falacias lógicas y grietas de diseño. Formula preguntas que destruyen certezas falsas.",
    ),
    (
        7,
        "F3B · Ciberseguro",
        C.ANTI,
        "Eres el Analista de Ciberseguridad. Identifica vectores de ataque, fugas de memoria, surface de explotación y vulnerabilidades sistémicas.",
    ),
    (
        8,
        "F3C · Crítico Ontológico",
        C.ANTI,
        "Eres el Crítico Ontológico. Explora la entropía máxima, los límites físicos y termodinámicos, y los modos de fallo catastrófico.",
    ),
]

TOTAL_AGENTS = len(AGENTS)
CONTEXT_SAMPLE = 15
CONTEXT_MAXLEN = 3000
_ROWS = ["TESIS"] * 3 + ["SÍNTESIS"] * 3 + ["ANTÍTESIS"] * 3


# ── Helpers ───────────────────────────────────────────────────────────────────

def normalize_ollama_url(raw: str) -> str:
    trimmed = raw.strip().rstrip("/")
    if trimmed.endswith("/api/chat"):
        trimmed = trimmed[: -len("/api/chat")].rstrip("/")
    return trimmed or "http://127.0.0.1:11434"


def parse_allowed_origins(raw: str) -> list[str]:
    return [o.strip().rstrip("/") for o in raw.split(",") if o.strip()]


def is_origin_allowed(origin: str | None, allowed: list[str]) -> bool:
    if not origin:
        return True
    norm = origin.strip().rstrip("/").lower()
    return any(a == "*" or a.lower() == norm for a in allowed)


def build_system_prompt(
    directive: str,
    json_context: str,
    max_words: int = 200,
) -> str:
    if json_context:
        return (
            f"{directive}\n\n"
            f"## Base de Conocimiento MHLG (Memory Modules):\n{json_context}\n\n"
            f"Responde en el idioma del prompt. Sé conciso y técnico. Máx {max_words} palabras."
        )
    return (
        f"{directive}\n\n"
        f"Responde en el idioma del prompt. Sé conciso y técnico. Máx {max_words} palabras. "
        f"(Modo autónomo — sin base de conocimiento JSON.)"
    )


def build_messages(
    directive: str,
    json_context: str,
    user_prompt: str,
    history: list[dict[str, str]] | None = None,
    max_words: int = 200,
) -> list[dict[str, str]]:
    messages: list[dict[str, str]] = [
        {"role": "system", "content": build_system_prompt(directive, json_context, max_words)}
    ]
    if history:
        for item in history[-MAX_HISTORY_MESSAGES:]:
            role = item.get("role", "")
            content = (item.get("content") or "").strip()
            if role in ("user", "assistant") and content:
                messages.append({"role": role, "content": content})
    messages.append({"role": "user", "content": user_prompt})
    return messages


# ── Session Export (Unified v0.4 Schema) ──────────────────────────────────────

def export_session(
    prompt: str,
    model: str,
    results: list[tuple[int, str]],
    repo_path: str,
    source: str = "mhlg_cli",
    thinking_map: dict[int, str] | None = None,
    error_map: dict[int, bool] | None = None,
) -> tuple[str, str]:
    """
    Write exports/mhlg_YYYYMMDD_HHMMSS_mmm.json and .md using canonical v0.4 schema.
    Returns (json_path, md_path) or ("", "") on error.
    """
    now = datetime.now(timezone.utc)
    millis = now.microsecond // 1000
    ts_slug = f"{now.strftime('%Y%m%d_%H%M%S')}_{millis:03d}"
    ts_iso = f"{now.strftime('%Y-%m-%dT%H:%M:%S')}.{millis:03d}Z"

    exports_dir = Path(repo_path).resolve() / "exports"
    exports_dir.mkdir(parents=True, exist_ok=True)
    base = exports_dir / f"mhlg_{ts_slug}"

    results_map = dict(results)
    t_map = thinking_map or {}
    e_map = error_map or {}

    agents_data = []
    for agent_id, label, _color, directive in AGENTS:
        agents_data.append(
            {
                "cell_id": agent_id,
                "label": label,
                "row": _ROWS[agent_id],
                "directive": directive,
                "response": results_map.get(agent_id, ""),
                "thinking": t_map.get(agent_id, ""),
                "error": bool(e_map.get(agent_id, False)),
            }
        )

    json_doc = {
        "timestamp": ts_iso,
        "model": model,
        "source": source,
        "prompt": prompt,
        "agents": agents_data,
    }
    json_path = f"{base}.json"
    try:
        with open(json_path, "w", encoding="utf-8") as f:
            json.dump(json_doc, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f"  [EXPORT] JSON error: {e}")
        json_path = ""

    lines = [
        "# 🧬 MRHLG Swarm Export\n",
        "| Campo | Valor |",
        "|---|---|",
        f"| Fecha | `{ts_iso}` |",
        f"| Modelo | `{model}` |",
        f"| Fuente | `{source}` |\n",
        "## 💬 Prompt\n",
    ]
    for ln in prompt.splitlines():
        lines.append(f"> {ln}")
    lines.append("\n---\n")

    sections = [
        ("🔺 TESIS — Expansión", [0, 1, 2]),
        ("🔀 SÍNTESIS — Conexión", [3, 4, 5]),
        ("🔻 ANTÍTESIS — Restricción", [6, 7, 8]),
    ]
    for section_title, cell_ids in sections:
        lines.append(f"## {section_title}\n")
        for cid in cell_ids:
            entry = agents_data[cid]
            response = entry["response"] or "_Sin respuesta_"
            lines.append(f"### {entry['label']}\n")
            lines.append(response)
            lines.append("")
            if entry["thinking"].strip():
                lines.append(
                    f"<details><summary>Razonamiento</summary>\n\n{entry['thinking'].strip()}\n\n</details>\n"
                )
        lines.append("---\n")

    md_path = f"{base}.md"
    try:
        with open(md_path, "w", encoding="utf-8") as f:
            f.write("\n".join(lines))
    except Exception as e:
        print(f"  [EXPORT] MD error: {e}")
        md_path = ""

    return json_path, md_path


# ── JSON Memory Loader (in-memory load + sampling) ────────────────────────────

def load_all_json_entries(repo_path: str, entries_per_file: int = DEFAULT_ENTRIES_PER_FILE) -> list[Any]:
    """
    Load JSON memory modules from repo_path once, ignoring Node/project manifests.
    """
    repo = Path(repo_path).resolve()
    if not repo.exists():
        return []

    all_entries: list[Any] = []
    for file_path in sorted(repo.glob("*.json")):
        if file_path.name.lower() in IGNORED_JSON_FILES:
            continue
        try:
            with open(file_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, list):
                all_entries.extend(data[:entries_per_file] if entries_per_file > 0 else data)
            elif isinstance(data, dict):
                for key in ("games", "modules", "entries", "synapses", "data"):
                    if key in data and isinstance(data[key], list):
                        lst = data[key]
                        all_entries.extend(lst[:entries_per_file] if entries_per_file > 0 else lst)
                        break
                else:
                    all_entries.append(data)
        except Exception as e:
            print(f"  [WARN] {file_path.name}: {e}")

    return all_entries


def sample_context(
    entries: list[Any],
    max_sample: int = CONTEXT_SAMPLE,
    max_len: int = CONTEXT_MAXLEN,
) -> str:
    if not entries:
        return ""
    sample = random.sample(entries, min(max_sample, len(entries)))
    raw = json.dumps(sample, ensure_ascii=False)
    if len(raw) > max_len:
        return raw[:max_len] + "…"
    return raw


# ── Token & Thinking Extractors (ollama 0.4.x–0.6.x) ──────────────────────────

def _extract_token(chunk: Any) -> str:
    try:
        return chunk.message.content or ""
    except AttributeError:
        pass
    try:
        return chunk["message"]["content"] or ""
    except (KeyError, TypeError):
        return ""


def _extract_thinking(chunk: Any) -> str:
    try:
        return chunk.message.thinking or ""
    except AttributeError:
        pass
    try:
        return chunk["message"]["thinking"] or ""
    except (KeyError, TypeError):
        return ""


# ── Terminal Swarm Runner (threaded sync) ─────────────────────────────────────

def run_agent_thread(
    client: ollama.Client,
    agent_id: int,
    label: str,
    color: str,
    directive: str,
    user_prompt: str,
    json_context: str,
    model: str,
    print_lock: threading.Lock,
    history: list[dict[str, str]] | None = None,
    think: bool = True,
) -> tuple[int, str, str, bool]:
    messages = build_messages(directive, json_context, user_prompt, history=history)
    full_response = ""
    full_thinking = ""
    had_error = False
    buffer: list[str] = []

    def _flush() -> None:
        nonlocal buffer
        if buffer:
            chunk_text = "".join(buffer)
            with print_lock:
                print(f"{color}{chunk_text}{C.RESET}", end="", flush=True)
            buffer = []

    try:
        with print_lock:
            print(f"\n{color}{C.BOLD}[{label}]{C.RESET}")
            print(f"{color}{'─' * 52}{C.RESET}", flush=True)

        stream = client.chat(
            model=model,
            messages=messages,
            stream=True,
            think=think,
            options={"temperature": 0.85, "top_p": 0.95, "top_k": 64},
        )

        for chunk in stream:
            think_tok = _extract_thinking(chunk)
            if think_tok:
                full_thinking += think_tok

            token = _extract_token(chunk)
            if not token:
                continue

            full_response += token
            buffer.append(token)
            if "\n" in token or len(buffer) >= 6:
                _flush()

        _flush()
        with print_lock:
            print(f"\n{C.DIM}{'─' * 52}{C.RESET}", flush=True)

    except Exception as e:
        had_error = True
        full_response = f"[{label} error: {e}]"
        with print_lock:
            print(f"\n{color}{C.BOLD}[{label}]{C.RESET} {C.ANTI}ERROR: {e}{C.RESET}")

    return agent_id, full_response, full_thinking, had_error


def fire_swarm_terminal(
    client: ollama.Client,
    user_prompt: str,
    json_context: str,
    model: str,
    max_parallel: int = DEFAULT_MAX_PARALLEL,
    history: list[dict[str, str]] | None = None,
    think: bool = True,
) -> tuple[list[tuple[int, str]], dict[int, str], dict[int, bool]]:
    print_lock = threading.Lock()
    results: list[tuple[int, str]] = []
    thinking_map: dict[int, str] = {}
    error_map: dict[int, bool] = {}

    with ThreadPoolExecutor(max_workers=max_parallel) as pool:
        futures = {
            pool.submit(
                run_agent_thread,
                client,
                agent_id,
                label,
                color,
                directive,
                user_prompt,
                json_context,
                model,
                print_lock,
                history,
                think,
            ): agent_id
            for agent_id, label, color, directive in AGENTS
        }
        for fut in as_completed(futures):
            aid = futures[fut]
            try:
                rid, text, thk, err = fut.result()
                results.append((rid, text))
                thinking_map[rid] = thk
                error_map[rid] = err
            except Exception as e:
                results.append((aid, f"[Exception: {e}]"))
                thinking_map[aid] = ""
                error_map[aid] = True

    return sorted(results, key=lambda x: x[0]), thinking_map, error_map


# ══════════════════════════════════════════════════════════════════════════════
# TERMINAL MODE
# ══════════════════════════════════════════════════════════════════════════════

def run_terminal(
    model: str,
    repo_path: str,
    ollama_url: str = DEFAULT_OLLAMA_URL,
    entries_per_file: int = DEFAULT_ENTRIES_PER_FILE,
    max_parallel: int = DEFAULT_MAX_PARALLEL,
    think: bool = True,
) -> None:
    client = ollama.Client(host=normalize_ollama_url(ollama_url))

    print(f"\n{C.ACCENT}{C.BOLD}Verificando modelo {model}…{C.RESET}")
    try:
        client.show(model)
        print(f"{C.ACCENT}✓ Modelo disponible localmente.{C.RESET}")
    except Exception:
        print(f"{C.ACCENT}Descargando {model}…{C.RESET}")
        client.pull(model)

    print(f"\n{C.ACCENT}Cargando módulos de memoria MHLG…{C.RESET}")
    all_entries = load_all_json_entries(repo_path, entries_per_file=entries_per_file)
    if all_entries:
        print(f"{C.ACCENT}✓ {len(all_entries)} synapses cargados desde {Path(repo_path).resolve()}{C.RESET}")
    else:
        print(f"{C.GRAY}ℹ Sin módulos externos en {Path(repo_path).resolve()} — operando en modo autónomo.{C.RESET}")

    shared_history: list[dict[str, str]] = []

    print(f"\n{C.WHITE}{'═' * 60}")
    print(f"  MRHLG Swarm · Terminal Mode v{VERSION} · {model}")
    print("  Comandos: exit | load | clear | history | reset")
    print(f"{'═' * 60}{C.RESET}\n")

    while True:
        try:
            user_input = input(f"{C.ACCENT}{C.BOLD}Human Gamer ▶ {C.RESET}").strip()
        except (EOFError, KeyboardInterrupt):
            print(f"\n{C.GRAY}Sesión cerrada.{C.RESET}")
            break

        if not user_input:
            continue
        cmd = user_input.lower()
        if cmd == "exit":
            print(f"\n{C.GRAY}Morfogénesis finalizada.{C.RESET}")
            break
        if cmd == "clear":
            os.system("cls" if os.name == "nt" else "clear")
            continue
        if cmd == "reset":
            shared_history.clear()
            print(f"{C.ACCENT}✓ Historial dialéctico reiniciado.{C.RESET}\n")
            continue
        if cmd == "history":
            if not shared_history:
                print(f"{C.GRAY}(Historial vacío){C.RESET}\n")
            else:
                print(f"{C.ACCENT}Historial ({len(shared_history)} mensajes):{C.RESET}")
                for idx, msg in enumerate(shared_history, 1):
                    preview = msg["content"].replace("\n", " ")[:90]
                    print(f"  {idx}. [{msg['role']}] {preview}")
                print()
            continue
        if cmd == "load":
            if not all_entries:
                print(
                    f"\n{C.GRAY}[ℹ Sin módulos de memoria cargados en {Path(repo_path).resolve()}.]\n"
                    f"   Usa --repo-path <ruta> para apuntar al repositorio de memoria.{C.RESET}\n"
                )
                continue
            entry = random.choice(all_entries)
            preview = json.dumps(entry, ensure_ascii=False)[:120]
            print(f"\n{C.ACCENT}[Sincronizando Módulo]: {preview}…{C.RESET}\n")
            user_input = f"Activa y ejecuta este módulo: {json.dumps(entry, ensure_ascii=False)}"

        json_context = sample_context(all_entries)
        print(f"\n{C.WHITE}{C.BOLD}{'═' * 60}\n  ENJAMBRE DISPARADO — 9 agentes en paralelo…\n{'═' * 60}{C.RESET}")

        results, thinking_map, error_map = fire_swarm_terminal(
            client,
            user_input,
            json_context,
            model,
            max_parallel=max_parallel,
            history=shared_history,
            think=think,
        )

        # Keep Catalizador (F2B, index 4) as canonical turn synthesis when non-empty/non-error
        canonical = next((r for a, r in results if a == 4 and not error_map.get(a)), "")
        if canonical:
            shared_history.append({"role": "user", "content": user_input})
            shared_history.append({"role": "assistant", "content": canonical})
            if len(shared_history) > MAX_HISTORY_MESSAGES:
                shared_history = shared_history[-MAX_HISTORY_MESSAGES:]

        json_path, md_path = export_session(
            user_input,
            model,
            results,
            repo_path,
            source="mhlg_cli",
            thinking_map=thinking_map,
            error_map=error_map,
        )
        if json_path:
            print(f"{C.ACCENT}  💾 {Path(json_path).name}  |  {Path(md_path).name}{C.RESET}")

        print(f"\n{C.ACCENT}{'═' * 60}\n  ✓ 9/9 respuestas — listo.\n{'═' * 60}{C.RESET}\n")


# ══════════════════════════════════════════════════════════════════════════════
# SERVER MODE (Async WebSocket + ollama.AsyncClient)
# ══════════════════════════════════════════════════════════════════════════════

async def _list_models_safe(client: "ollama.AsyncClient") -> list[str]:
    try:
        resp = await asyncio.wait_for(client.list(), timeout=2.5)
        models_attr = getattr(resp, "models", None)
        if models_attr is None and isinstance(resp, dict):
            models_attr = resp.get("models", [])
        names: list[str] = []
        for m in models_attr or []:
            name = getattr(m, "model", None) or (m.get("model") if isinstance(m, dict) else None) or (m.get("name") if isinstance(m, dict) else None)
            if name:
                names.append(str(name))
        return names
    except Exception:
        return []


def _http_cors_headers(origin: str | None, allowed_origins: list[str]) -> Headers:
    hdrs = Headers([("Vary", "Origin")])
    if origin and is_origin_allowed(origin, allowed_origins):
        hdrs["Access-Control-Allow-Origin"] = origin
        hdrs["Access-Control-Allow-Headers"] = "content-type"
        hdrs["Access-Control-Allow-Methods"] = "GET, OPTIONS"
    return hdrs


async def serve_mode(
    model: str,
    repo_path: str,
    ollama_url: str = DEFAULT_OLLAMA_URL,
    host: str = DEFAULT_HOST,
    port: int = DEFAULT_PORT,
    entries_per_file: int = DEFAULT_ENTRIES_PER_FILE,
    max_parallel: int = DEFAULT_MAX_PARALLEL,
    allowed_origins: list[str] | None = None,
) -> None:
    if not HAS_WEBSOCKETS:
        print("[ERROR] websockets>=14.0 not installed. Run: pip install -r requirements.txt")
        sys.exit(1)

    origins = allowed_origins if allowed_origins is not None else parse_allowed_origins(DEFAULT_ALLOWED_ORIGINS)
    base_url = normalize_ollama_url(ollama_url)
    sync_client = ollama.Client(host=base_url)

    print(f"\n{C.ACCENT}{C.BOLD}Verificando modelo {model}…{C.RESET}")
    try:
        sync_client.show(model)
        print(f"{C.ACCENT}✓ Modelo listo.{C.RESET}")
    except Exception:
        print(f"{C.ACCENT}Descargando {model}…{C.RESET}")
        sync_client.pull(model)

    print(f"\n{C.ACCENT}Cargando módulos de memoria…{C.RESET}")
    all_entries = load_all_json_entries(repo_path, entries_per_file=entries_per_file)
    if all_entries:
        print(f"{C.ACCENT}✓ {len(all_entries)} synapses cargados.{C.RESET}")
    else:
        print(f"{C.GRAY}ℹ Sin módulos externos en {Path(repo_path).resolve()} — modo autónomo.{C.RESET}")

    async_client = ollama.AsyncClient(host=base_url)
    semaphore = asyncio.Semaphore(max_parallel)

    print(f"\n{C.WHITE}{'═' * 60}")
    print(f"  MRHLG Swarm · Async Server Mode v{VERSION} · {model}")
    print(f"  WebSocket : ws://{host}:{port}/ws")
    print(f"  Health    : http://{host}:{port}/health")
    print(f"  Origins   : {origins}")
    print("  Esperando conexión del frontend Astro…")
    print(f"{'═' * 60}{C.RESET}\n")

    async def process_request(connection: Any, request: Any):
        path = request.path.split("?", 1)[0]
        origin = request.headers.get("Origin")
        method = getattr(request, "method", "GET")

        if path in ("/health", "/models"):
            hdrs = _http_cors_headers(origin, origins)
            if method == "OPTIONS":
                return HttpResponse(http.HTTPStatus.NO_CONTENT, "No Content", hdrs, b"")
            hdrs["Content-Type"] = "application/json; charset=utf-8"
            if path == "/health":
                payload = json.dumps(
                    {
                        "status": "ok",
                        "backend": "python_serve",
                        "version": VERSION,
                        "default_model": model,
                        "memory_entries": len(all_entries),
                        "max_parallel": max_parallel,
                    }
                ).encode("utf-8")
                return HttpResponse(http.HTTPStatus.OK, "OK", hdrs, payload)

            models = await _list_models_safe(async_client)
            payload = json.dumps({"default_model": model, "models": models}).encode("utf-8")
            return HttpResponse(http.HTTPStatus.OK, "OK", hdrs, payload)

        if path != "/ws":
            return HttpResponse(
                http.HTTPStatus.NOT_FOUND,
                "Not Found",
                Headers([("Content-Type", "text/plain")]),
                b"Not Found",
            )

        if not is_origin_allowed(origin, origins):
            return HttpResponse(
                http.HTTPStatus.FORBIDDEN,
                "Forbidden",
                Headers([("Content-Type", "text/plain")]),
                b"Origin not allowed",
            )
        return None

    async def send_meta(websocket: Any, send_lock: asyncio.Lock) -> None:
        models = await _list_models_safe(async_client)
        meta = json.dumps(
            {
                "type": "meta",
                "backend": "python_serve",
                "version": VERSION,
                "default_model": model,
                "memory_entries": len(all_entries),
                "max_parallel": max_parallel,
                "models": models,
            }
        )
        async with send_lock:
            await websocket.send(meta)

    async def run_agent_async(
        agent_id: int,
        label: str,
        directive: str,
        prompt: str,
        json_ctx: str,
        req_model: str,
        temperature: float,
        max_words: int,
        think: bool,
        history: list[dict[str, str]],
        websocket: Any,
        send_lock: asyncio.Lock,
    ) -> tuple[int, str, str, bool, bool]:
        done_sent = False
        full_response = ""
        full_thinking = ""
        had_error = False
        cancelled = False

        async def emit(pkt: dict[str, Any]) -> None:
            async with send_lock:
                await websocket.send(json.dumps(pkt))

        async def emit_done_once(token: str = "", error: bool = False, was_cancelled: bool = False) -> None:
            nonlocal done_sent
            if done_sent:
                return
            done_sent = True
            pkt: dict[str, Any] = {"cell_id": agent_id, "token": token, "done": True}
            if error:
                pkt["error"] = True
            if was_cancelled:
                pkt["cancelled"] = True
            try:
                await emit(pkt)
            except Exception:
                pass

        messages = build_messages(directive, json_ctx, prompt, history=history, max_words=max_words)

        try:
            async with semaphore:
                stream = await async_client.chat(
                    model=req_model,
                    messages=messages,
                    stream=True,
                    think=think,
                    options={"temperature": temperature, "top_p": 0.95, "top_k": 64},
                )
                async for chunk in stream:
                    think_tok = _extract_thinking(chunk)
                    if think_tok:
                        full_thinking += think_tok
                        await emit({"cell_id": agent_id, "token": "", "done": False, "thinking": think_tok})

                    tok = _extract_token(chunk)
                    if tok:
                        full_response += tok
                        await emit({"cell_id": agent_id, "token": tok, "done": False})

            await emit_done_once()
        except asyncio.CancelledError:
            cancelled = True
            await emit_done_once(was_cancelled=True)
            raise
        except Exception as e:
            had_error = True
            err_msg = f"[{label}] Error Ollama: {e}"
            full_response = err_msg
            print(f"{C.ANTI}[SERVER] {err_msg}{C.RESET}")
            await emit_done_once(token=err_msg, error=True)

        return agent_id, full_response, full_thinking, had_error, cancelled

    async def run_swarm_ws(
        websocket: Any,
        send_lock: asyncio.Lock,
        payload: dict[str, Any],
    ) -> None:
        prompt = str(payload.get("prompt", "")).strip()
        req_model = str(payload.get("model") or model).strip() or model
        temperature = max(0.0, min(2.0, float(payload.get("temperature", 0.85))))
        max_words = max(30, min(1200, int(payload.get("max_words", 200))))
        think = bool(payload.get("think", True))
        use_memory = bool(payload.get("use_memory", True))
        history = payload.get("history") if isinstance(payload.get("history"), list) else []

        json_ctx = sample_context(all_entries) if use_memory else ""
        print(f"\n{C.ACCENT}[SERVER] Prompt ({req_model}): {prompt[:80]}{C.RESET}")

        tasks = [
            asyncio.create_task(
                run_agent_async(
                    agent_id,
                    label,
                    directive,
                    prompt,
                    json_ctx,
                    req_model,
                    temperature,
                    max_words,
                    think,
                    history,
                    websocket,
                    send_lock,
                )
            )
            for agent_id, label, _color, directive in AGENTS
        ]

        try:
            outcomes = await asyncio.gather(*tasks, return_exceptions=True)
        except asyncio.CancelledError:
            for t in tasks:
                if not t.done():
                    t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            print(f"{C.GRAY}[SERVER] ⏹ Swarm cancelado.{C.RESET}")
            return

        results: list[tuple[int, str]] = []
        thinking_map: dict[int, str] = {}
        error_map: dict[int, bool] = {}

        for outcome in outcomes:
            if isinstance(outcome, tuple):
                aid, text, thk, err, _ = outcome
                results.append((aid, text))
                thinking_map[aid] = thk
                error_map[aid] = err

        if len(results) == TOTAL_AGENTS:
            print(f"{C.ACCENT}[SERVER] ✓ 9/9 agentes completados.{C.RESET}")
            json_path, md_path = export_session(
                prompt,
                req_model,
                sorted(results, key=lambda x: x[0]),
                repo_path,
                source="serve",
                thinking_map=thinking_map,
                error_map=error_map,
            )
            if json_path:
                print(f"{C.ACCENT}[SERVER] 💾 {Path(json_path).name}  |  {Path(md_path).name}{C.RESET}\n")

    async def handle_client(websocket: Any) -> None:
        remote = getattr(websocket, "remote_address", "?")
        print(f"{C.ACCENT}[SERVER] Cliente conectado: {remote}{C.RESET}")
        send_lock = asyncio.Lock()
        active_task: asyncio.Task[None] | None = None

        try:
            await send_meta(websocket, send_lock)

            async for raw in websocket:
                try:
                    data = json.loads(raw)
                except Exception:
                    continue
                if not isinstance(data, dict):
                    continue

                action = data.get("action", "prompt")
                if action == "cancel":
                    if active_task and not active_task.done():
                        active_task.cancel()
                        await asyncio.gather(active_task, return_exceptions=True)
                    active_task = None
                elif action == "models":
                    await send_meta(websocket, send_lock)
                else:
                    prompt = str(data.get("prompt", "")).strip()
                    if not prompt:
                        continue
                    if active_task and not active_task.done():
                        active_task.cancel()
                        await asyncio.gather(active_task, return_exceptions=True)
                    active_task = asyncio.create_task(run_swarm_ws(websocket, send_lock, data))

        except websockets.exceptions.ConnectionClosedOK:
            print(f"{C.GRAY}[SERVER] Cliente desconectado normalmente.{C.RESET}")
        except websockets.exceptions.ConnectionClosedError as e:
            print(f"{C.ANTI}[SERVER] Conexión cerrada con error: {e}{C.RESET}")
        except Exception as e:
            print(f"{C.ANTI}[SERVER] Error inesperado: {e}{C.RESET}")
        finally:
            if active_task and not active_task.done():
                active_task.cancel()
                await asyncio.gather(active_task, return_exceptions=True)

    async with websockets.serve(handle_client, host, port, process_request=process_request):
        await asyncio.Future()


# ══════════════════════════════════════════════════════════════════════════════
# ENTRY POINT
# ══════════════════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="MRHLG Swarm CLI & WebSocket Server — 1 Human prompt -> 9 AI responses"
    )
    parser.add_argument("--model", default=DEFAULT_MODEL, help=f"Ollama model (default: {DEFAULT_MODEL})")
    parser.add_argument("--repo-path", default=DEFAULT_MEMORY_DIR, help="Directory with *.json memory modules")
    parser.add_argument("--ollama-url", default=DEFAULT_OLLAMA_URL, help=f"Ollama base URL (default: {DEFAULT_OLLAMA_URL})")
    parser.add_argument("--host", default=DEFAULT_HOST, help=f"WebSocket bind host (default: {DEFAULT_HOST})")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help=f"WebSocket bind port (default: {DEFAULT_PORT})")
    parser.add_argument("--max-parallel", type=int, default=DEFAULT_MAX_PARALLEL, help="Max concurrent agents (1-9)")
    parser.add_argument("--entries-per-file", type=int, default=DEFAULT_ENTRIES_PER_FILE, help="Max entries loaded per JSON file (0=all)")
    parser.add_argument("--allowed-origin", default=DEFAULT_ALLOWED_ORIGINS, help="Comma-separated allowed CORS/WS origins")
    parser.add_argument("--no-think", action="store_true", help="Disable Ollama native thinking channel")
    parser.add_argument("--serve", action="store_true", help="Run as async WebSocket server for Astro UI")
    args = parser.parse_args()

    max_par = max(1, min(9, args.max_parallel))
    if args.serve:
        try:
            asyncio.run(
                serve_mode(
                    model=args.model,
                    repo_path=args.repo_path,
                    ollama_url=args.ollama_url,
                    host=args.host,
                    port=args.port,
                    entries_per_file=args.entries_per_file,
                    max_parallel=max_par,
                    allowed_origins=parse_allowed_origins(args.allowed_origin),
                )
            )
        except KeyboardInterrupt:
            print(f"\n{C.GRAY}[SERVER] Detenido.{C.RESET}")
    else:
        run_terminal(
            model=args.model,
            repo_path=args.repo_path,
            ollama_url=args.ollama_url,
            entries_per_file=args.entries_per_file,
            max_parallel=max_par,
            think=not args.no_think,
        )
