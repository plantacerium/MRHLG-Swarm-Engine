//! MRHLG Swarm Resonance Engine — Rust WebSocket Backend v0.4.0
//!
//! v0.4 improvements:
//!   - Shared reqwest::Client & configurable Semaphore for Ollama concurrency
//!   - Single-emission guarantee for `done: true` per cell (`done_sent`)
//!   - UTF-8 safe truncation in `build_context` (char boundary)
//!   - Proper HTTP status & Ollama JSON `error` checking + propagation
//!   - Native `thinking` field streaming + `action: "cancel"` / `"models"` / `meta`
//!   - Multi-turn `history` support + configurable `temperature`, `max_words`, `use_memory`
//!   - Externalized configuration via env vars and CLI flags
//!   - Strict Origin/CORS validation & unified UTC millisecond export schema

use actix_web::{
    http::header, web, App, HttpRequest, HttpResponse, HttpResponseBuilder, HttpServer,
};
use actix_ws::Message;
use bytes::Bytes;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use std::{
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{watch, Semaphore};

// ─── Constants & Canonical Matrix ─────────────────────────────────────────────

const VERSION: &str = "0.4.0";
const DEFAULT_OLLAMA_URL: &str = "http://127.0.0.1:11434";
const DEFAULT_OLLAMA_MODEL: &str = "gemma4:e4b";
const DEFAULT_HOST: &str = "127.0.0.1";
const DEFAULT_PORT: u16 = 8080;
const DEFAULT_MEMORY_DIR: &str = ".";
const DEFAULT_MAX_PARALLEL: usize = 9;
const DEFAULT_ENTRIES_PER_FILE: usize = 50;
const DEFAULT_ALLOWED_ORIGIN: &str = "http://localhost:4321,http://127.0.0.1:4321";

const CONNECT_TIMEOUT_S: u64 = 10;
const INFERENCE_TIMEOUT_S: u64 = 600;
const TAGS_TIMEOUT_S: u64 = 2;
const HEARTBEAT_S: u64 = 20;
const CONTEXT_SAMPLE: usize = 12;
const CONTEXT_MAX_CHARS: usize = 3000;
const MAX_HISTORY_MESSAGES: usize = 6;

const IGNORED_JSON_FILES: [&str; 6] = [
    "package.json",
    "package-lock.json",
    "tsconfig.json",
    "jsconfig.json",
    "composer.json",
    ".eslintrc.json",
];

// Canonical 3×3 Dialectical Matrix
pub const SYSTEM_DIRECTIVES: [(&str, &str); 9] = [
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
];

// ─── Configuration ────────────────────────────────────────────────────────────

#[derive(Clone, Debug)]
struct Config {
    ollama_url: String,
    ollama_model: String,
    host: String,
    port: u16,
    memory_dir: PathBuf,
    max_parallel: usize,
    entries_per_file: usize,
    allowed_origins: Vec<String>,
}

fn normalize_ollama_url(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    trimmed
        .strip_suffix("/api/chat")
        .unwrap_or(trimmed)
        .trim_end_matches('/')
        .to_string()
}

fn parse_allowed_origins(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(|s| s.trim().trim_end_matches('/').to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

impl Config {
    fn from_env_and_args() -> Self {
        let mut ollama_url =
            std::env::var("OLLAMA_URL").unwrap_or_else(|_| DEFAULT_OLLAMA_URL.to_string());
        let mut ollama_model =
            std::env::var("OLLAMA_MODEL").unwrap_or_else(|_| DEFAULT_OLLAMA_MODEL.to_string());
        let mut host = std::env::var("MHLG_HOST").unwrap_or_else(|_| DEFAULT_HOST.to_string());
        let mut port: u16 = std::env::var("MHLG_PORT")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(DEFAULT_PORT);
        let mut memory_dir = PathBuf::from(
            std::env::var("MHLG_MEMORY_DIR").unwrap_or_else(|_| DEFAULT_MEMORY_DIR.to_string()),
        );
        let mut max_parallel: usize = std::env::var("MHLG_MAX_PARALLEL")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(DEFAULT_MAX_PARALLEL);
        let mut entries_per_file: usize = std::env::var("MHLG_ENTRIES_PER_FILE")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(DEFAULT_ENTRIES_PER_FILE);
        let mut allowed_origin_raw = std::env::var("MHLG_ALLOWED_ORIGIN")
            .unwrap_or_else(|_| DEFAULT_ALLOWED_ORIGIN.to_string());

        let args: Vec<String> = std::env::args().collect();
        let mut i = 1;
        while i < args.len() {
            let arg = &args[i];
            let next = args.get(i + 1).cloned();
            match arg.as_str() {
                "--model" => {
                    if let Some(v) = next {
                        ollama_model = v;
                        i += 1;
                    }
                }
                "--memory-dir" => {
                    if let Some(v) = next {
                        memory_dir = PathBuf::from(v);
                        i += 1;
                    }
                }
                "--port" => {
                    if let Some(v) = next {
                        if let Ok(p) = v.parse() {
                            port = p;
                        }
                        i += 1;
                    }
                }
                "--host" => {
                    if let Some(v) = next {
                        host = v;
                        i += 1;
                    }
                }
                "--ollama-url" => {
                    if let Some(v) = next {
                        ollama_url = v;
                        i += 1;
                    }
                }
                "--max-parallel" => {
                    if let Some(v) = next {
                        if let Ok(m) = v.parse() {
                            max_parallel = m;
                        }
                        i += 1;
                    }
                }
                "--entries-per-file" => {
                    if let Some(v) = next {
                        if let Ok(n) = v.parse() {
                            entries_per_file = n;
                        }
                        i += 1;
                    }
                }
                "--allowed-origin" => {
                    if let Some(v) = next {
                        allowed_origin_raw = v;
                        i += 1;
                    }
                }
                _ => {}
            }
            i += 1;
        }

        Self {
            ollama_url: normalize_ollama_url(&ollama_url),
            ollama_model,
            host,
            port,
            memory_dir,
            max_parallel: max_parallel.clamp(1, 9),
            entries_per_file,
            allowed_origins: parse_allowed_origins(&allowed_origin_raw),
        }
    }
}

// ─── Wire & Internal Types ────────────────────────────────────────────────────

#[derive(Deserialize, Clone, Debug)]
struct HistoryMessage {
    role: String,
    content: String,
}

#[derive(Deserialize, Debug)]
struct ClientMessage {
    #[serde(default)]
    action: Option<String>,
    #[serde(default)]
    prompt: Option<String>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    temperature: Option<f64>,
    #[serde(default)]
    max_words: Option<usize>,
    #[serde(default)]
    think: Option<bool>,
    #[serde(default)]
    use_memory: Option<bool>,
    #[serde(default)]
    history: Option<Vec<HistoryMessage>>,
}

#[derive(Clone, Debug)]
struct SwarmRequest {
    prompt: String,
    model: String,
    temperature: f64,
    max_words: usize,
    think: bool,
    use_memory: bool,
    history: Vec<HistoryMessage>,
}

#[derive(Serialize)]
struct StreamPacket {
    cell_id: usize,
    token: String,
    done: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    thinking: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cancelled: Option<bool>,
}

#[derive(Serialize)]
struct MetaPacket {
    #[serde(rename = "type")]
    kind: &'static str,
    backend: &'static str,
    version: &'static str,
    default_model: String,
    memory_entries: usize,
    max_parallel: usize,
    models: Vec<String>,
}

#[derive(Debug, PartialEq, Eq)]
struct NdjsonEvent {
    content: Option<String>,
    thinking: Option<String>,
    done: bool,
    error: Option<String>,
}

#[derive(Debug)]
struct AgentResult {
    cell_id: usize,
    response: String,
    thinking: String,
    error: bool,
    cancelled: bool,
}

// ─── Shared State ─────────────────────────────────────────────────────────────

struct AppState {
    config: Arc<Config>,
    http_client: reqwest::Client,
    entries: Arc<Vec<serde_json::Value>>,
    request_count: Arc<AtomicUsize>,
    semaphore: Arc<Semaphore>,
}

// ─── JSON Loader ──────────────────────────────────────────────────────────────

fn is_ignored_json_file(path: &Path) -> bool {
    let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
        return false;
    };
    IGNORED_JSON_FILES
        .iter()
        .any(|ignored| name.eq_ignore_ascii_case(ignored))
}

fn extract_json_entries(val: serde_json::Value, entries_per_file: usize) -> Vec<serde_json::Value> {
    let take_slice = |arr: Vec<serde_json::Value>| -> Vec<serde_json::Value> {
        if entries_per_file == 0 {
            arr
        } else {
            arr.into_iter().take(entries_per_file).collect()
        }
    };

    match val {
        serde_json::Value::Array(arr) => take_slice(arr),
        serde_json::Value::Object(mut map) => {
            for key in ["games", "modules", "entries", "synapses", "data"] {
                if let Some(serde_json::Value::Array(arr)) = map.remove(key) {
                    return take_slice(arr);
                }
            }
            vec![serde_json::Value::Object(map)]
        }
        other => vec![other],
    }
}

fn load_json_entries(memory_dir: &Path, entries_per_file: usize) -> Vec<serde_json::Value> {
    let pattern = memory_dir.join("*.json");
    let pattern_str = pattern.to_string_lossy();
    let paths = match glob::glob(&pattern_str) {
        Ok(g) => g,
        Err(e) => {
            eprintln!("[MRHLG] glob error: {e}");
            return vec![];
        }
    };

    let mut all: Vec<serde_json::Value> = Vec::new();
    let mut file_count = 0usize;

    for result in paths {
        let path = match result {
            Ok(p) => p,
            Err(e) => {
                eprintln!("[MRHLG] path error: {e}");
                continue;
            }
        };
        if is_ignored_json_file(&path) {
            continue;
        }
        let content = match std::fs::read_to_string(&path) {
            Ok(c) => c,
            Err(e) => {
                eprintln!("[MRHLG] read {:?}: {e}", path);
                continue;
            }
        };
        match serde_json::from_str::<serde_json::Value>(&content) {
            Ok(val) => {
                all.extend(extract_json_entries(val, entries_per_file));
                file_count += 1;
            }
            Err(e) => eprintln!("[MRHLG] parse {:?}: {e}", path),
        }
    }

    if all.is_empty() {
        println!(
            "[MRHLG] ℹ No external memory modules in {:?} — running in autonomous mode.",
            memory_dir
        );
    } else {
        println!(
            "[MRHLG] ✓ Loaded {} entries from {} JSON module(s) in {:?}",
            all.len(),
            file_count,
            memory_dir
        );
    }
    all
}

// ─── UTF-8 Safe Truncation & Context Builder ──────────────────────────────────

fn truncate_utf8(s: &str, max_chars: usize) -> &str {
    match s.char_indices().nth(max_chars) {
        Some((idx, _)) => &s[..idx],
        None => s,
    }
}

fn build_context(entries: &[serde_json::Value], count: &AtomicUsize) -> String {
    if entries.is_empty() {
        return String::new();
    }
    let n = entries.len();
    let c = count.fetch_add(1, Ordering::Relaxed);
    let off = c.wrapping_mul(13) % n;
    let sz = CONTEXT_SAMPLE.min(n);
    let sample: Vec<&serde_json::Value> = (0..sz).map(|i| &entries[(off + i) % n]).collect();
    let raw = serde_json::to_string(&sample).unwrap_or_default();
    if raw.chars().count() > CONTEXT_MAX_CHARS {
        format!("{}…[truncated]", truncate_utf8(&raw, CONTEXT_MAX_CHARS))
    } else {
        raw
    }
}

// ─── NDJSON Parser & Emitters ─────────────────────────────────────────────────

fn parse_ndjson_line(line: &str) -> Option<NdjsonEvent> {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return None;
    }
    let val = serde_json::from_str::<serde_json::Value>(trimmed).ok()?;
    let error = val["error"].as_str().map(|s| s.to_string());
    let content = val["message"]["content"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string());
    let thinking = val["message"]["thinking"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string());
    let done = val["done"].as_bool().unwrap_or(false);
    Some(NdjsonEvent {
        content,
        thinking,
        done,
        error,
    })
}

fn emit_packet(tx: &tokio::sync::mpsc::UnboundedSender<String>, pkt: &StreamPacket) {
    if let Ok(s) = serde_json::to_string(pkt) {
        let _ = tx.send(s);
    }
}

fn emit_done_once(
    tx: &tokio::sync::mpsc::UnboundedSender<String>,
    done_sent: &mut bool,
    cell_id: usize,
    token: &str,
    error: bool,
    cancelled: bool,
) {
    if *done_sent {
        return;
    }
    *done_sent = true;
    emit_packet(
        tx,
        &StreamPacket {
            cell_id,
            token: token.to_string(),
            done: true,
            thinking: None,
            error: if error { Some(true) } else { None },
            cancelled: if cancelled { Some(true) } else { None },
        },
    );
}

// ─── Ollama Helpers ───────────────────────────────────────────────────────────

async fn fetch_ollama_models(client: &reqwest::Client, ollama_url: &str) -> Vec<String> {
    let url = format!("{ollama_url}/api/tags");
    let Ok(resp) = client
        .get(&url)
        .timeout(Duration::from_secs(TAGS_TIMEOUT_S))
        .send()
        .await
    else {
        return vec![];
    };
    if !resp.status().is_success() {
        return vec![];
    }
    let Ok(val) = resp.json::<serde_json::Value>().await else {
        return vec![];
    };
    val["models"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|m| {
                    m["name"]
                        .as_str()
                        .or_else(|| m["model"].as_str())
                        .map(|s| s.to_string())
                })
                .collect()
        })
        .unwrap_or_default()
}

fn extract_ollama_error(body: &str) -> String {
    if let Ok(val) = serde_json::from_str::<serde_json::Value>(body) {
        if let Some(msg) = val["error"].as_str() {
            return msg.to_string();
        }
    }
    let trimmed = body.trim();
    if trimmed.is_empty() {
        "sin detalle".to_string()
    } else {
        truncate_utf8(trimmed, 240).to_string()
    }
}

// ─── Async Agent Runner ───────────────────────────────────────────────────────

async fn run_agent(
    cell_id: usize,
    label: String,
    directive: String,
    req: Arc<SwarmRequest>,
    context: Arc<String>,
    ollama_url: String,
    client: reqwest::Client,
    semaphore: Arc<Semaphore>,
    mut cancel_rx: watch::Receiver<bool>,
    tx: Arc<tokio::sync::mpsc::UnboundedSender<String>>,
) -> AgentResult {
    let mut full_text = String::new();
    let mut full_thinking = String::new();
    let mut done_sent = false;

    if *cancel_rx.borrow() {
        emit_done_once(&tx, &mut done_sent, cell_id, "", false, true);
        return AgentResult {
            cell_id,
            response: full_text,
            thinking: full_thinking,
            error: false,
            cancelled: true,
        };
    }

    // Acquire concurrency permit while watching for cancellation
    let _permit = tokio::select! {
        res = semaphore.acquire() => match res {
            Ok(p) => p,
            Err(_) => {
                let err_msg = format!("[{label}] Semáforo cerrado.");
                emit_done_once(&tx, &mut done_sent, cell_id, &err_msg, true, false);
                return AgentResult { cell_id, response: err_msg, thinking: full_thinking, error: true, cancelled: false };
            }
        },
        _ = cancel_rx.changed() => {
            emit_done_once(&tx, &mut done_sent, cell_id, "", false, true);
            return AgentResult { cell_id, response: full_text, thinking: full_thinking, error: false, cancelled: true };
        }
    };

    let max_words = req.max_words;
    let system = if context.is_empty() {
        format!(
            "{directive}\n\nResponde en el idioma del prompt. Sé conciso y técnico. Máx {max_words} palabras. (Modo autónomo — sin base de conocimiento JSON.)"
        )
    } else {
        format!(
            "{directive}\n\n## Base de Conocimiento MHLG (Memory Modules):\n{context}\n\nResponde en el idioma del prompt. Sé conciso y técnico. Máx {max_words} palabras."
        )
    };

    let mut messages = vec![serde_json::json!({ "role": "system", "content": system })];
    let history_start = req.history.len().saturating_sub(MAX_HISTORY_MESSAGES);
    for h in &req.history[history_start..] {
        let role = match h.role.as_str() {
            "user" | "assistant" => h.role.as_str(),
            _ => continue,
        };
        if !h.content.trim().is_empty() {
            messages.push(serde_json::json!({ "role": role, "content": h.content }));
        }
    }
    messages.push(serde_json::json!({ "role": "user", "content": req.prompt }));

    let chat_url = format!("{ollama_url}/api/chat");
    let body = serde_json::json!({
        "model": req.model,
        "messages": messages,
        "think": req.think,
        "options": {
            "temperature": req.temperature,
            "top_p": 0.95,
            "top_k": 64
        },
        "stream": true
    });

    let resp = tokio::select! {
        res = client.post(&chat_url).json(&body).send() => match res {
            Ok(r) => r,
            Err(e) => {
                eprintln!("[{label}] request failed: {e}");
                let err_tok = format!(
                    "[{label}] Ollama no responde ({e}) — asegúrate de que 'ollama serve' está activo."
                );
                emit_done_once(&tx, &mut done_sent, cell_id, &err_tok, true, false);
                return AgentResult {
                    cell_id,
                    response: err_tok,
                    thinking: full_thinking,
                    error: true,
                    cancelled: false,
                };
            }
        },
        _ = cancel_rx.changed() => {
            emit_done_once(&tx, &mut done_sent, cell_id, "", false, true);
            return AgentResult {
                cell_id,
                response: full_text,
                thinking: full_thinking,
                error: false,
                cancelled: true,
            };
        }
    };

    if !resp.status().is_success() {
        let status = resp.status();
        let err_body = resp.text().await.unwrap_or_default();
        let detail = extract_ollama_error(&err_body);
        let err_tok = format!("[{label}] Error Ollama (HTTP {status}): {detail}");
        eprintln!("{err_tok}");
        emit_done_once(&tx, &mut done_sent, cell_id, &err_tok, true, false);
        return AgentResult {
            cell_id,
            response: err_tok,
            thinking: full_thinking,
            error: true,
            cancelled: false,
        };
    }

    let mut body_stream = resp.bytes_stream();
    let mut remainder: Vec<u8> = Vec::new();
    let mut had_error = false;
    let mut was_cancelled = false;

    'stream: loop {
        tokio::select! {
            _ = cancel_rx.changed() => {
                if *cancel_rx.borrow() {
                    was_cancelled = true;
                    break 'stream;
                }
            }
            next_chunk = body_stream.next() => {
                let Some(chunk_result) = next_chunk else { break 'stream; };
                let chunk = match chunk_result {
                    Ok(b) => b,
                    Err(e) => {
                        eprintln!("[{label}] stream error: {e}");
                        let err_tok = format!("\n[{label}] Error de stream: {e}");
                        full_text.push_str(&err_tok);
                        had_error = true;
                        emit_done_once(&tx, &mut done_sent, cell_id, &err_tok, true, false);
                        break 'stream;
                    }
                };

                remainder.extend_from_slice(&chunk);

                while let Some(nl) = remainder.iter().position(|&b| b == b'\n') {
                    let line_bytes: Vec<u8> = remainder.drain(..=nl).collect();
                    let line = String::from_utf8_lossy(&line_bytes);
                    let Some(ev) = parse_ndjson_line(&line) else {
                        continue;
                    };

                    if let Some(err_msg) = ev.error {
                        let err_tok = format!("[{label}] Error Ollama: {err_msg}");
                        full_text.push_str(&err_tok);
                        had_error = true;
                        emit_done_once(&tx, &mut done_sent, cell_id, &err_tok, true, false);
                        break 'stream;
                    }

                    if let Some(think_tok) = ev.thinking {
                        full_thinking.push_str(&think_tok);
                        emit_packet(
                            &tx,
                            &StreamPacket {
                                cell_id,
                                token: String::new(),
                                done: false,
                                thinking: Some(think_tok),
                                error: None,
                                cancelled: None,
                            },
                        );
                    }

                    if let Some(tok) = ev.content {
                        full_text.push_str(&tok);
                        emit_packet(
                            &tx,
                            &StreamPacket {
                                cell_id,
                                token: tok,
                                done: false,
                                thinking: None,
                                error: None,
                                cancelled: None,
                            },
                        );
                    }

                    if ev.done {
                        emit_done_once(&tx, &mut done_sent, cell_id, "", false, false);
                        break 'stream;
                    }
                }
            }
        }
    }

    if !was_cancelled && !remainder.is_empty() && !done_sent {
        let tail = String::from_utf8_lossy(&remainder);
        if let Some(ev) = parse_ndjson_line(&tail) {
            if let Some(err_msg) = ev.error {
                let err_tok = format!("[{label}] Error Ollama: {err_msg}");
                full_text.push_str(&err_tok);
                had_error = true;
                emit_done_once(&tx, &mut done_sent, cell_id, &err_tok, true, false);
            } else {
                if let Some(think_tok) = ev.thinking {
                    full_thinking.push_str(&think_tok);
                    emit_packet(
                        &tx,
                        &StreamPacket {
                            cell_id,
                            token: String::new(),
                            done: false,
                            thinking: Some(think_tok),
                            error: None,
                            cancelled: None,
                        },
                    );
                }
                if let Some(tok) = ev.content {
                    full_text.push_str(&tok);
                    emit_packet(
                        &tx,
                        &StreamPacket {
                            cell_id,
                            token: tok,
                            done: false,
                            thinking: None,
                            error: None,
                            cancelled: None,
                        },
                    );
                }
            }
        }
    }

    emit_done_once(&tx, &mut done_sent, cell_id, "", had_error, was_cancelled);

    AgentResult {
        cell_id,
        response: full_text,
        thinking: full_thinking,
        error: had_error,
        cancelled: was_cancelled,
    }
}

// ─── Inference Orchestrator ───────────────────────────────────────────────────

async fn run_inference(
    req: SwarmRequest,
    mut ws_out: actix_ws::Session,
    state: web::Data<AppState>,
    cancel_rx: watch::Receiver<bool>,
) {
    let context = if req.use_memory {
        Arc::new(build_context(&state.entries, &state.request_count))
    } else {
        Arc::new(String::new())
    };
    let req = Arc::new(req);

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let tx = Arc::new(tx);

    let mut fwd_cancel = cancel_rx.clone();
    let fwd = tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                _ = fwd_cancel.changed() => {
                    if *fwd_cancel.borrow() {
                        // Drain already-queued final done/cancelled packets briefly
                        while let Ok(pkt) = rx.try_recv() {
                            if ws_out.text(pkt).await.is_err() {
                                break;
                            }
                        }
                        break;
                    }
                }
                maybe_pkt = rx.recv() => {
                    let Some(packet) = maybe_pkt else { break; };
                    if ws_out.text(packet).await.is_err() {
                        break;
                    }
                }
            }
        }
    });

    let handles: Vec<(usize, tokio::task::JoinHandle<AgentResult>)> = SYSTEM_DIRECTIVES
        .iter()
        .enumerate()
        .map(|(cell_id, (label, directive))| {
            let h = tokio::spawn(run_agent(
                cell_id,
                (*label).to_string(),
                (*directive).to_string(),
                Arc::clone(&req),
                Arc::clone(&context),
                state.config.ollama_url.clone(),
                state.http_client.clone(),
                Arc::clone(&state.semaphore),
                cancel_rx.clone(),
                Arc::clone(&tx),
            ));
            (cell_id, h)
        })
        .collect();

    let mut agent_results: Vec<AgentResult> = Vec::with_capacity(SYSTEM_DIRECTIVES.len());
    for (cell_id, h) in handles {
        match h.await {
            Ok(res) => agent_results.push(res),
            Err(e) => {
                eprintln!("[MRHLG] Agent {cell_id} join error: {e}");
                agent_results.push(AgentResult {
                    cell_id,
                    response: format!("[Agent {cell_id}] Join error: {e}"),
                    thinking: String::new(),
                    error: true,
                    cancelled: false,
                });
            }
        }
    }
    agent_results.sort_by_key(|r| r.cell_id);

    drop(tx);
    let _ = fwd.await;

    let any_cancelled = *cancel_rx.borrow() || agent_results.iter().any(|r| r.cancelled);
    if any_cancelled {
        println!("[MRHLG] ⏹ Swarm cancelled by client.");
        return;
    }

    println!("[MRHLG] ✓ 9/9 agents complete.");
    export_session(&req.prompt, &req.model, "rust_backend", &agent_results).await;
}

// ─── UTC Timestamp & Unified Export ───────────────────────────────────────────

/// Converts milliseconds since Unix epoch into `(YYYY-MM-DDTHH:MM:SS.mmmZ, YYYYMMDD_HHMMSS_mmm)`.
fn format_utc_timestamp(ts_millis: u128) -> (String, String) {
    let total_secs = (ts_millis / 1000) as i64;
    let millis = (ts_millis % 1000) as u32;

    let days = total_secs.div_euclid(86_400);
    let secs_of_day = total_secs.rem_euclid(86_400);
    let hour = secs_of_day / 3600;
    let minute = (secs_of_day % 3600) / 60;
    let second = secs_of_day % 60;

    // Howard Hinnant civil-from-days algorithm
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if m <= 2 { 1 } else { 0 };

    let iso = format!(
        "{year:04}-{m:02}-{d:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z"
    );
    let slug = format!(
        "{year:04}{m:02}{d:02}_{hour:02}{minute:02}{second:02}_{millis:03}"
    );
    (iso, slug)
}

async fn export_session(
    prompt: &str,
    model: &str,
    source: &str,
    results: &[AgentResult],
) {
    if let Err(e) = tokio::fs::create_dir_all("exports").await {
        eprintln!("[EXPORT] Cannot create exports/ dir: {e}");
        return;
    }

    let ts_millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let (ts_iso, slug) = format_utc_timestamp(ts_millis);
    let base = format!("exports/mhlg_{slug}");

    let agents_json: Vec<serde_json::Value> = results
        .iter()
        .map(|r| {
            let (label, directive) = SYSTEM_DIRECTIVES[r.cell_id];
            let row = match r.cell_id {
                0..=2 => "TESIS",
                3..=5 => "SÍNTESIS",
                _ => "ANTÍTESIS",
            };
            serde_json::json!({
                "cell_id": r.cell_id,
                "label": label,
                "row": row,
                "directive": directive,
                "response": r.response,
                "thinking": r.thinking,
                "error": r.error,
            })
        })
        .collect();

    let json_doc = serde_json::json!({
        "timestamp": ts_iso,
        "model": model,
        "source": source,
        "prompt": prompt,
        "agents": agents_json,
    });

    let json_path = format!("{base}.json");
    match serde_json::to_string_pretty(&json_doc) {
        Ok(json_str) => match tokio::fs::write(&json_path, json_str.as_bytes()).await {
            Ok(_) => println!("[MRHLG] 💾 Exported JSON → {json_path}"),
            Err(e) => eprintln!("[EXPORT] Write {json_path}: {e}"),
        },
        Err(e) => eprintln!("[EXPORT] JSON serialise error: {e}"),
    }

    let md_str = build_markdown_export(prompt, model, source, &ts_iso, results);
    let md_path = format!("{base}.md");
    match tokio::fs::write(&md_path, md_str.as_bytes()).await {
        Ok(_) => println!("[MRHLG] 💾 Exported MD   → {md_path}"),
        Err(e) => eprintln!("[EXPORT] Write {md_path}: {e}"),
    }
}

fn build_markdown_export(
    prompt: &str,
    model: &str,
    source: &str,
    ts_iso: &str,
    results: &[AgentResult],
) -> String {
    let mut md = String::new();

    md.push_str("# 🧬 MRHLG Swarm Export\n\n");
    md.push_str("| Campo | Valor |\n|---|---|\n");
    md.push_str(&format!("| Fecha | `{ts_iso}` |\n"));
    md.push_str(&format!("| Modelo | `{model}` |\n"));
    md.push_str(&format!("| Fuente | `{source}` |\n\n"));

    md.push_str("## 💬 Prompt\n\n");
    for line in prompt.lines() {
        md.push_str(&format!("> {line}\n"));
    }
    md.push_str("\n---\n\n");

    let sections: [(&str, [usize; 3]); 3] = [
        ("🔺 TESIS — Expansión", [0, 1, 2]),
        ("🔀 SÍNTESIS — Conexión", [3, 4, 5]),
        ("🔻 ANTÍTESIS — Restricción", [6, 7, 8]),
    ];

    for (section_title, cell_ids) in &sections {
        md.push_str(&format!("## {section_title}\n\n"));
        for &cid in cell_ids {
            let (label, _) = SYSTEM_DIRECTIVES[cid];
            let res = results.iter().find(|r| r.cell_id == cid);
            let body = res
                .map(|r| r.response.as_str())
                .filter(|s| !s.is_empty())
                .unwrap_or("_Sin respuesta_");
            md.push_str(&format!("### {label}\n\n{body}\n\n"));
            if let Some(r) = res {
                if !r.thinking.trim().is_empty() {
                    md.push_str(&format!(
                        "<details><summary>Razonamiento</summary>\n\n{}\n\n</details>\n\n",
                        r.thinking.trim()
                    ));
                }
            }
        }
        md.push_str("---\n\n");
    }

    md
}

// ─── CORS & Origin Validation ─────────────────────────────────────────────────

fn is_origin_allowed(origin: &str, allowed: &[String]) -> bool {
    let normalized = origin.trim().trim_end_matches('/');
    allowed
        .iter()
        .any(|a| a == "*" || a.eq_ignore_ascii_case(normalized))
}

fn apply_cors(
    req: &HttpRequest,
    config: &Config,
    mut builder: HttpResponseBuilder,
) -> HttpResponseBuilder {
    builder.insert_header((header::VARY, "Origin"));
    if let Some(origin) = req.headers().get(header::ORIGIN).and_then(|v| v.to_str().ok()) {
        if is_origin_allowed(origin, &config.allowed_origins) {
            builder.insert_header((header::ACCESS_CONTROL_ALLOW_ORIGIN, origin));
            builder.insert_header((header::ACCESS_CONTROL_ALLOW_HEADERS, "content-type"));
            builder.insert_header((header::ACCESS_CONTROL_ALLOW_METHODS, "GET, OPTIONS"));
        }
    }
    builder
}

// ─── WebSocket Handler ────────────────────────────────────────────────────────

async fn build_meta_json(state: &AppState) -> String {
    let models = fetch_ollama_models(&state.http_client, &state.config.ollama_url).await;
    let pkt = MetaPacket {
        kind: "meta",
        backend: "rust_backend",
        version: VERSION,
        default_model: state.config.ollama_model.clone(),
        memory_entries: state.entries.len(),
        max_parallel: state.config.max_parallel,
        models,
    };
    serde_json::to_string(&pkt).unwrap_or_default()
}

async fn ws_handler(
    req: HttpRequest,
    stream: web::Payload,
    state: web::Data<AppState>,
) -> Result<HttpResponse, actix_web::Error> {
    if let Some(origin) = req.headers().get(header::ORIGIN).and_then(|v| v.to_str().ok()) {
        if !is_origin_allowed(origin, &state.config.allowed_origins) {
            return Ok(HttpResponse::Forbidden().body("Origin not allowed"));
        }
    }

    let (response, session, mut msg_stream) = actix_ws::handle(&req, stream)?;

    actix_web::rt::spawn(async move {
        let mut session = session;
        let mut active_cancel: Option<watch::Sender<bool>> = None;

        // Send initial metadata packet with available Ollama models
        let meta = build_meta_json(&state).await;
        if !meta.is_empty() && session.text(meta).await.is_err() {
            return;
        }

        let mut heartbeat = tokio::time::interval(Duration::from_secs(HEARTBEAT_S));
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        heartbeat.tick().await;

        loop {
            tokio::select! {
                biased;

                msg = msg_stream.next() => {
                    match msg {
                        Some(Ok(Message::Text(text))) => {
                            let payload = match serde_json::from_str::<ClientMessage>(&text) {
                                Ok(p) => p,
                                Err(e) => {
                                    eprintln!("[MRHLG] bad payload: {e}");
                                    continue;
                                }
                            };

                            let action = payload.action.as_deref().unwrap_or("prompt");
                            match action {
                                "cancel" => {
                                    if let Some(tx) = active_cancel.take() {
                                        let _ = tx.send(true);
                                    }
                                }
                                "models" => {
                                    let meta = build_meta_json(&state).await;
                                    if !meta.is_empty() && session.text(meta).await.is_err() {
                                        break;
                                    }
                                }
                                _ => {
                                    let prompt = payload.prompt.unwrap_or_default().trim().to_string();
                                    if prompt.is_empty() {
                                        continue;
                                    }

                                    // Cancel any prior in-flight swarm on this connection
                                    if let Some(prev_tx) = active_cancel.take() {
                                        let _ = prev_tx.send(true);
                                    }

                                    let (cancel_tx, cancel_rx) = watch::channel(false);
                                    active_cancel = Some(cancel_tx);

                                    let swarm_req = SwarmRequest {
                                        prompt: prompt.clone(),
                                        model: payload
                                            .model
                                            .map(|m| m.trim().to_string())
                                            .filter(|m| !m.is_empty())
                                            .unwrap_or_else(|| state.config.ollama_model.clone()),
                                        temperature: payload.temperature.unwrap_or(0.85).clamp(0.0, 2.0),
                                        max_words: payload.max_words.unwrap_or(200).clamp(30, 1200),
                                        think: payload.think.unwrap_or(true),
                                        use_memory: payload.use_memory.unwrap_or(true),
                                        history: payload.history.unwrap_or_default(),
                                    };

                                    println!(
                                        "[MRHLG] → Prompt ({}): {}",
                                        swarm_req.model,
                                        truncate_utf8(&prompt, 80)
                                    );

                                    let out_session = session.clone();
                                    let st = state.clone();
                                    tokio::spawn(async move {
                                        run_inference(swarm_req, out_session, st, cancel_rx).await;
                                    });
                                }
                            }
                        }
                        Some(Ok(Message::Ping(b))) => {
                            let _ = session.pong(&b).await;
                        }
                        Some(Ok(Message::Pong(_))) => {}
                        Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                        _ => {}
                    }
                }

                _ = heartbeat.tick() => {
                    if session.ping(&Bytes::from_static(b"mhlg")).await.is_err() {
                        break;
                    }
                }
            }
        }

        if let Some(tx) = active_cancel.take() {
            let _ = tx.send(true);
        }
    });

    Ok(response)
}

// ─── HTTP Endpoints ───────────────────────────────────────────────────────────

async fn health(req: HttpRequest, state: web::Data<AppState>) -> HttpResponse {
    let body = serde_json::json!({
        "status": "ok",
        "backend": "rust_backend",
        "version": VERSION,
        "default_model": state.config.ollama_model,
        "memory_entries": state.entries.len(),
        "max_parallel": state.config.max_parallel,
    });
    apply_cors(&req, &state.config, HttpResponse::Ok()).json(body)
}

async fn models_endpoint(req: HttpRequest, state: web::Data<AppState>) -> HttpResponse {
    let models = fetch_ollama_models(&state.http_client, &state.config.ollama_url).await;
    let body = serde_json::json!({
        "default_model": state.config.ollama_model,
        "models": models,
    });
    apply_cors(&req, &state.config, HttpResponse::Ok()).json(body)
}

async fn cors_preflight(req: HttpRequest, state: web::Data<AppState>) -> HttpResponse {
    apply_cors(&req, &state.config, HttpResponse::NoContent()).finish()
}

// ─── Entry Point ──────────────────────────────────────────────────────────────

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    let config = Config::from_env_and_args();

    println!("╔══════════════════════════════════════════════════╗");
    println!("║   MRHLG Swarm Resonance Engine — Rust v{VERSION}    ║");
    println!("╚══════════════════════════════════════════════════╝");
    println!();

    let entries = load_json_entries(&config.memory_dir, config.entries_per_file);

    let http_client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(CONNECT_TIMEOUT_S))
        .timeout(Duration::from_secs(INFERENCE_TIMEOUT_S))
        .build()
        .expect("Failed to construct shared reqwest::Client");

    let bind_addr = (config.host.clone(), config.port);
    let semaphore = Arc::new(Semaphore::new(config.max_parallel));
    let state = web::Data::new(AppState {
        config: Arc::new(config),
        http_client,
        entries: Arc::new(entries),
        request_count: Arc::new(AtomicUsize::new(0)),
        semaphore,
    });

    println!(
        "[MRHLG] WebSocket  : ws://{}:{}/ws",
        state.config.host, state.config.port
    );
    println!(
        "[MRHLG] Health     : http://{}:{}/health",
        state.config.host, state.config.port
    );
    println!("[MRHLG] Ollama     : {} ({})", state.config.ollama_url, state.config.ollama_model);
    println!("[MRHLG] Concurrency: max {} parallel agents", state.config.max_parallel);
    println!("[MRHLG] Origins    : {:?}", state.config.allowed_origins);
    println!();

    HttpServer::new(move || {
        App::new()
            .app_data(state.clone())
            .route("/ws", web::get().to(ws_handler))
            .route("/health", web::get().to(health))
            .route("/health", web::method(actix_web::http::Method::OPTIONS).to(cors_preflight))
            .route("/models", web::get().to(models_endpoint))
            .route("/models", web::method(actix_web::http::Method::OPTIONS).to(cors_preflight))
    })
    .bind(bind_addr)?
    .run()
    .await
}

// ─── Unit Tests ───────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_truncate_utf8_multibyte() {
        let s = "áéíóúñ🚀hola";
        assert_eq!(truncate_utf8(s, 0), "");
        assert_eq!(truncate_utf8(s, 6), "áéíóúñ");
        assert_eq!(truncate_utf8(s, 7), "áéíóúñ🚀");
        assert_eq!(truncate_utf8(s, 50), s);
    }

    #[test]
    fn test_build_context_empty_and_rotation() {
        let empty: Vec<serde_json::Value> = vec![];
        let counter = AtomicUsize::new(0);
        assert_eq!(build_context(&empty, &counter), "");

        let entries: Vec<serde_json::Value> = (0..20)
            .map(|i| serde_json::json!({ "id": i, "txt": "síntesis ñ🚀" }))
            .collect();
        let c1 = build_context(&entries, &counter);
        let c2 = build_context(&entries, &counter);
        assert!(!c1.is_empty());
        assert_ne!(c1, c2);
    }

    #[test]
    fn test_is_ignored_json_file() {
        assert!(is_ignored_json_file(Path::new("./package.json")));
        assert!(is_ignored_json_file(Path::new("PACKAGE-LOCK.JSON")));
        assert!(is_ignored_json_file(Path::new("tsconfig.json")));
        assert!(!is_ignored_json_file(Path::new("biomimetic-language.json")));
    }

    #[test]
    fn test_parse_ndjson_line_variants() {
        assert_eq!(parse_ndjson_line("   "), None);
        assert_eq!(parse_ndjson_line("{bad json"), None);

        let tok = parse_ndjson_line(
            r#"{"message":{"role":"assistant","content":"hola","thinking":"plan"},"done":false}"#,
        )
        .unwrap();
        assert_eq!(tok.content.as_deref(), Some("hola"));
        assert_eq!(tok.thinking.as_deref(), Some("plan"));
        assert!(!tok.done);
        assert_eq!(tok.error, None);

        let done = parse_ndjson_line(r#"{"message":{"content":""},"done":true}"#).unwrap();
        assert_eq!(done.content, None);
        assert!(done.done);

        let err = parse_ndjson_line(r#"{"error":"model 'gemma4:e4b' not found"}"#).unwrap();
        assert_eq!(err.error.as_deref(), Some("model 'gemma4:e4b' not found"));
    }

    #[test]
    fn test_format_utc_timestamp_known_epochs() {
        let (iso0, slug0) = format_utc_timestamp(0);
        assert_eq!(iso0, "1970-01-01T00:00:00.000Z");
        assert_eq!(slug0, "19700101_000000_000");

        // 2026-12-18T09:30:45.123Z -> check exact millisecond formatting
        let millis: u128 = 1_797_586_245_123;
        let (iso, slug) = format_utc_timestamp(millis);
        assert_eq!(iso, "2026-12-18T09:30:45.123Z");
        assert_eq!(slug, "20261218_093045_123");
    }

    #[test]
    fn test_build_markdown_export_structure() {
        let results = vec![AgentResult {
            cell_id: 0,
            response: "Propuesta modular".to_string(),
            thinking: "Paso 1".to_string(),
            error: false,
            cancelled: false,
        }];
        let md = build_markdown_export(
            "Prueba",
            "gemma4:e4b",
            "rust_backend",
            "2026-12-18T09:30:45.123Z",
            &results,
        );
        assert!(md.contains("# 🧬 MRHLG Swarm Export"));
        assert!(md.contains("`2026-12-18T09:30:45.123Z`"));
        assert!(md.contains("### F1A · Arquitecto"));
        assert!(md.contains("Propuesta modular"));
        assert!(md.contains("<details><summary>Razonamiento</summary>"));
        assert!(md.contains("### F3C · Crítico Ontológico"));
        assert!(md.contains("_Sin respuesta_"));
    }
}
