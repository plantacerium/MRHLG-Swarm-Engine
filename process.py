"""
process.py — MRHLG Memory Module Aggregator
===========================================
Loads external *.json memory modules, extracts synapse entries,
and writes a unified mhlg_ollama_dataset.json compatible with Ollama
multi-turn chat format (system / user / assistant roles).

Usage:
    python process.py [--repo-path ../memory-repo] [--output mhlg_ollama_dataset.json]
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from typing import Any

# Force UTF-8 output on Windows (avoids cp1252 UnicodeEncodeError)
if sys.platform == "win32":
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8")

IGNORED_JSON_FILES = {
    "package.json",
    "package-lock.json",
    "tsconfig.json",
    "jsconfig.json",
    "composer.json",
    ".eslintrc.json",
}

# ── Canonical 3×3 Dialectical Matrix System Directives ────────────────────────
SYSTEM_DIRECTIVES = [
    (
        "F1A · Arquitecto",
        "Eres el Arquitecto de Sistemas. Diseña patrones, infraestructuras y abstracciones ideales. Propón diseños elegantes y escalables.",
    ),
    (
        "F1B · Pragmático",
        "Eres el Pragmático. Escribe código directo, limpio, de bajo nivel, sin rodeos. Entrega la solución más concreta y ejecutable posible.",
    ),
    (
        "F1C · Explorador",
        "Eres el Explorador Lateral. Realiza saltos abstractos sin censura. Conecta el prompt con ideas radicalmente inesperadas pero coherentes.",
    ),
    (
        "F2A · Traductor",
        "Eres el Traductor Puente. Fusiona la visión arquitectónica con las restricciones críticas. Sintetiza lo ideal con lo posible en lenguaje claro.",
    ),
    (
        "F2B · Catalizador",
        "Eres el Catalizador de Síntesis. Acelera la convergencia entre código pragmático y vectores de seguridad. Genera híbridos resilientes.",
    ),
    (
        "F2C · Orquestador",
        "Eres el Orquestador de Emergencia. Produce la respuesta más emergente si todos los nodos colaboraran perfectamente bajo límites ontológicos estrictos.",
    ),
    (
        "F3A · Crítico Socrático",
        "Eres el Crítico Socrático. Usa la mayéutica para exponer deuda técnica, falacias lógicas y grietas de diseño. Formula preguntas que destruyen certezas falsas.",
    ),
    (
        "F3B · Ciberseguro",
        "Eres el Analista de Ciberseguridad. Identifica vectores de ataque, fugas de memoria, surface de explotación y vulnerabilidades sistémicas.",
    ),
    (
        "F3C · Crítico Ontológico",
        "Eres el Crítico Ontológico. Explora la entropía máxima, los límites físicos y termodinámicos, y los modos de fallo catastrófico.",
    ),
]


def extract_entries(data: Any, source_file: str) -> list[dict[str, Any]]:
    """
    Robustly extract synapse/game dict entries from any JSON structure:
    - A top-level list of synapse objects
    - An object with a 'games', 'modules', 'entries', 'synapses', or 'data' list
    - A single dict object (wrapped into a 1-item list)
    """
    raw_entries: list[Any] = []

    if isinstance(data, list):
        raw_entries = data
    elif isinstance(data, dict):
        for key in ("games", "modules", "entries", "synapses", "data"):
            if key in data and isinstance(data[key], list):
                raw_entries = data[key]
                break
        if not raw_entries:
            raw_entries = [data]
    else:
        print(f"  [WARN] Skipping {source_file}: unexpected root type {type(data).__name__}")
        return []

    valid: list[dict[str, Any]] = []
    for idx, item in enumerate(raw_entries):
        if isinstance(item, dict):
            valid.append(item)
        else:
            print(f"  [WARN] Skipping {source_file}[{idx}]: expected dict, got {type(item).__name__}")
    return valid


def build_dataset(repo_path: str, output_file: str) -> int:
    repo = Path(repo_path).resolve()
    output_name = Path(output_file).name
    json_files = sorted(repo.glob("*.json")) if repo.exists() else []
    json_files = [
        f
        for f in json_files
        if f.name != output_name and f.name.lower() not in IGNORED_JSON_FILES
    ]

    print(f"\n{'=' * 60}")
    print("  MRHLG Memory Module Aggregator")
    print(f"  Repository : {repo}")
    print(f"  JSON files found: {len(json_files)}")
    print(f"{'=' * 60}\n")

    all_entries: list[dict[str, Any]] = []

    for file_path in json_files:
        try:
            with open(file_path, "r", encoding="utf-8") as f:
                data = json.load(f)

            entries = extract_entries(data, file_path.name)
            all_entries.extend(entries)
            print(f"  [OK] {file_path.name:50s} -> {len(entries):4d} entries")

        except json.JSONDecodeError as e:
            print(f"  [ERR] {file_path.name}: JSON parse error -- {e}")
        except Exception as e:
            print(f"  [ERR] {file_path.name}: {e}")

    print(f"\n  Total synapse entries loaded: {len(all_entries)}")

    if not all_entries:
        print(
            "  [INFO] No se encontraron módulos de memoria MHLG en este directorio.\n"
            "         Si los módulos están en otro repositorio, indica:\n"
            "         python process.py --repo-path <ruta-al-repo-de-memoria>\n"
        )
        return 0

    ollama_dataset: list[list[dict[str, str]]] = []

    for entry in all_entries:
        if not isinstance(entry, dict):
            continue
        game = entry.get("game", "Módulo de Expansión Conceptual")
        mech = entry.get("mechanic", json.dumps(entry, ensure_ascii=False)[:200])
        h_role = entry.get("human_role", "")
        a_role = entry.get("ai_role", "")
        h_exp = entry.get("human_expansion", "")
        mod = entry.get("module", "")

        human_query = (
            f"Activa el módulo '{game}' (Módulo: {mod}). "
            f"Mecánica: {mech}. "
            f"Rol Humano: {h_role} "
            f"Expansión esperada: {h_exp}"
        ).strip()

        for agent_label, system_prompt in SYSTEM_DIRECTIVES:
            ai_response = (
                f"[{agent_label}] Módulo activado: '{game}'. "
                f"Rol IA: {a_role} "
                f"Mecánica en ejecución: {mech}"
            )
            ollama_dataset.append(
                [
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": human_query},
                    {"role": "assistant", "content": ai_response},
                ]
            )

    output_path = Path(output_file)
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(ollama_dataset, f, ensure_ascii=False, indent=2)

    print(f"\n  [OK] Dataset written to: {output_path.resolve()}")
    print(
        f"    {len(ollama_dataset)} fine-tuning examples "
        f"({len(all_entries)} entries × {len(SYSTEM_DIRECTIVES)} agents)"
    )
    print(f"{'=' * 60}\n")
    return len(ollama_dataset)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="MRHLG Memory Module Aggregator")
    parser.add_argument(
        "--repo-path",
        default="./",
        help="Path to the repository with JSON memory modules (default: ./)",
    )
    parser.add_argument(
        "--output",
        default="mhlg_ollama_dataset.json",
        help="Output dataset filename (default: mhlg_ollama_dataset.json)",
    )
    args = parser.parse_args()

    build_dataset(args.repo_path, args.output)
