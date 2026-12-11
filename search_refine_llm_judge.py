"""Ollama relevance judge for post-fusion search refine (search.refine.llm.job)."""

from __future__ import annotations

import json
import logging
import os
import re
from typing import Any

import httpx

logger = logging.getLogger(__name__)

REFINE_JOB_KIND = "search_refine_llm_judge"
REFINE_RESULT_KIND = "search_refine_llm_judge_result"


def _ollama_base() -> str:
    # GPU prod Ollama listens on :16942 (marc systemd), not stock :11434.
    explicit = (os.getenv("OLLAMA_URL") or os.getenv("OLLAMA_API_BASE_URL") or "").strip()
    if explicit:
        return explicit.rstrip("/")
    host = (os.getenv("OLLAMA_HOST") or "127.0.0.1").strip().rstrip("/")
    if host.startswith("http"):
        return host
    port = (os.getenv("OLLAMA_PORT") or "16942").strip()
    return f"http://{host}:{port}"


def _resolve_model(requested: str | None) -> str:
    if requested and requested not in ("search-refine-judge", ""):
        return requested
    return (
        os.getenv("SEARCH_REFINE_LLM_OLLAMA_MODEL")
        or os.getenv("OLLAMA_CHAT_MODEL")
        or os.getenv("OLLAMA_MODEL")
        or "gemma4:e4b-it-qat"
    )


def _parse_judge_json(raw: str) -> tuple[float | None, str | None, str | None]:
    text = raw.strip()
    start = text.find("{")
    end = text.rfind("}")
    if start >= 0 and end > start:
        text = text[start : end + 1]
    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        m = re.search(r"([0-9]*\.?[0-9]+)", raw)
        if m:
            return max(0.0, min(1.0, float(m.group(1)))), None, None
        return None, None, None
    if not isinstance(data, dict):
        return None, None, None
    score_raw = data.get("score")
    note = data.get("note")
    summary = data.get("summary")
    if note is not None:
        note = str(note).strip() or None
    if summary is not None:
        summary = str(summary).strip() or None
    try:
        score = float(score_raw)
    except (TypeError, ValueError):
        return None, note, summary
    if score > 1.0 and score <= 100.0:
        score = score / 100.0
    return max(0.0, min(1.0, score)), note, summary


def judge_search_hit(data: dict[str, Any]) -> dict[str, Any]:
    """Score one hit for query relevance via Ollama /api/chat."""
    correlation_id = str(data.get("correlation_id") or "")
    hit_id = str(data.get("hit_id") or "")
    query = str(data.get("query") or "").strip()
    title = str(data.get("title") or "").strip()
    text = str(data.get("text") or "").strip()
    model = _resolve_model(data.get("model") if isinstance(data.get("model"), str) else None)
    timeout_s = float(os.getenv("SEARCH_REFINE_LLM_JOB_TIMEOUT_S", "90"))

    if not correlation_id or not query or not text:
        return {
            "v": 1,
            "kind": REFINE_RESULT_KIND,
            "correlation_id": correlation_id,
            "hit_id": hit_id,
            "score": None,
            "note": None,
            "summary": None,
            "model": model,
            "degraded": True,
        }

    header = f"Title: {title}\n\n" if title else ""
    passage = (header + text)[:12000]
    system = (
        "You judge search result relevance for the user's query. Return ONLY JSON: "
        '{"score": <number 0-1>, "note": "<one short sentence on relevance>", '
        '"summary": "<2-4 sentences: what this passage says about the query>"}. '
        "score=1 highly relevant; 0 irrelevant."
    )
    user = f"Query: {query}\n\nPassage:\n{passage}"
    payload = {
        "model": model,
        "messages": [
            {"role": "system", "content": system},
            {"role": "user", "content": user},
        ],
        "stream": False,
        "options": {"temperature": 0.1, "top_p": 0.9},
    }
    try:
        with httpx.Client(timeout=timeout_s) as client:
            resp = client.post(f"{_ollama_base()}/api/chat", json=payload)
            resp.raise_for_status()
            body = resp.json()
        raw = ((body.get("message") or {}).get("content") or "").strip()
        score, note, summary = _parse_judge_json(raw)
        if score is None:
            raise ValueError("no parseable score")
        return {
            "v": 1,
            "kind": REFINE_RESULT_KIND,
            "correlation_id": correlation_id,
            "hit_id": hit_id,
            "score": score,
            "note": note,
            "summary": summary,
            "model": model,
            "degraded": False,
        }
    except Exception:
        logger.exception("search refine llm judge failed hit_id=%s", hit_id)
        return {
            "v": 1,
            "kind": REFINE_RESULT_KIND,
            "correlation_id": correlation_id,
            "hit_id": hit_id,
            "score": None,
            "note": None,
            "summary": None,
            "model": model,
            "degraded": True,
        }