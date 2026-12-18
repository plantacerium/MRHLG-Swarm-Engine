# Guía de Instalación y Configuración — MRHLG Swarm Resonance Engine (v0.4)

## 1. Prerrequisitos

| Componente | Versión recomendada | Uso |
|---|---|---|
| **Ollama** | `>= 0.6` (`0.40+` probado) | Inferencia local (`gemma4:e4b` u otro modelo) |
| **Rust / Cargo** | `rustc >= 1.78` (`edition = 2021`) | Backend WebSocket de alto rendimiento (`src/backend/main.rs`) |
| **Python** | `>= 3.10` (`3.13` probado) | CLI terminal, servidor `--serve`, agregador `process.py` y tests |
| **Node.js / npm** | `>= 22.12.0` | Frontend Astro 6 (`MosaicGrid.astro`) |

---

## 2. Preparar Ollama

```bash
# Iniciar servidor Ollama (si no está corriendo como servicio)
ollama serve

# Descargar el modelo por defecto
ollama pull gemma4:e4b
```

Comprueba los modelos disponibles con `ollama list`.

---

## 3. Instalación del Proyecto

### A. Frontend (Astro 6)

```bash
npm install
```

Para construir la salida estática en `dist/` o validar tipos TypeScript:

```bash
npm run check
npm run build
```

### B. Backend Rust (Opción principal)

```bash
cargo build --release
```

### C. Herramientas Python (Opción CLI o `--serve`)

```bash
pip install -r requirements.txt
```

> En Windows/Linux/macOS se recomienda usar un entorno virtual (`python -m venv .venv`).

---

## 4. Módulos de Memoria Externos

Los módulos `*.json` (sinapsis / juegos lingüísticos) residen en un repositorio separado. El motor funciona **sin errores en modo autónomo** si no hay módulos en la raíz, y excluye automáticamente `package.json`, `package-lock.json`, `tsconfig.json`, etc.

Para conectar el repositorio externo de memoria:

- **Backend Rust:**
  ```bash
  # Variable de entorno
  MHLG_MEMORY_DIR="/ruta/al/repo-de-memoria" cargo run --release
  # O flag CLI
  cargo run --release -- --memory-dir /ruta/al/repo-de-memoria
  ```
- **Python CLI / `--serve`:**
  ```bash
  python mhlg_cli.py --repo-path /ruta/al/repo-de-memoria
  python mhlg_cli.py --serve --repo-path /ruta/al/repo-de-memoria
  ```
- **Generar dataset fine-tuning (`mhlg_ollama_dataset.json`):**
  ```bash
  python process.py --repo-path /ruta/al/repo-de-memoria
  ```

---

## 5. Variables de Entorno y Flags

| Variable | Default | Flag CLI (Rust / Python) | Descripción |
|---|---|---|---|
| `OLLAMA_URL` | `http://127.0.0.1:11434` | `--ollama-url` | URL base del servidor Ollama |
| `OLLAMA_MODEL` | `gemma4:e4b` | `--model` | Modelo por defecto |
| `MHLG_HOST` | `127.0.0.1` | `--host` | Dirección de escucha del servidor WS |
| `MHLG_PORT` | `8080` | `--port` | Puerto del servidor WS |
| `MHLG_MEMORY_DIR` | `.` | `--memory-dir` / `--repo-path` | Carpeta con módulos `*.json` externos |
| `MHLG_MAX_PARALLEL` | `9` | `--max-parallel` | Agentes simultáneos hacia Ollama (`1..9`; útil reducirlo en GPUs con poca VRAM) |
| `MHLG_ENTRIES_PER_FILE` | `50` | `--entries-per-file` | Máximo de entradas leídas por archivo JSON (`0` = todas) |
| `MHLG_ALLOWED_ORIGIN` | `http://localhost:4321,http://127.0.0.1:4321` | `--allowed-origin` | Orígenes permitidos para CORS y WebSocket |
| `PUBLIC_WS_URL` | `ws://127.0.0.1:8080/ws` | *(Build/Dev Astro)* | Endpoint WebSocket al que se conecta la UI |

Ejemplo en PowerShell limitando concurrencia a 3 agentes y usando memoria externa:

```powershell
$env:MHLG_MAX_PARALLEL = "3"
$env:MHLG_MEMORY_DIR = "G:\GitHub\MRHLG-Memory-Modules"
cargo run --release
```

---

## 6. Verificación y Pruebas

```bash
# 1. Tests unitarios de Rust
cargo test

# 2. Tests de herramientas Python (requiere pytest)
pytest -v

# 3. Verificación de tipos y build de Astro
npm run check
npm run build
```
