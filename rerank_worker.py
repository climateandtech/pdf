#!/usr/bin/env python3
"""GPU SEARCH workers: web deepen + post-fusion refine LLM judge.

JetStream job → result (correlation_id). No platform resource_id required.
- search.web.summarize.* / search.web.rerank.* (cross-encoder)
- search.refine.llm.job (Ollama relevance judge)
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from pathlib import Path
from typing import Any

import nats

from config import NatsConfig
from search_refine_llm_judge import judge_search_hit
from worker_ack import ack_heartbeat, ensure_pull_subscribe, is_retryable_error

logger = logging.getLogger(__name__)

SUMMARIZE_FILTER = "search.web.summarize.*"
SUMMARIZE_DURABLE = "gpu_web_summarize_worker"
SUMMARIZE_RESULT_PREFIX = "search.web.summarize.result"

RERANK_FILTER = "search.web.rerank.*"
RERANK_DURABLE = "gpu_web_rerank_worker"
RERANK_RESULT_PREFIX = "search.web.rerank.result"

REFINE_LLM_FILTER = "search.refine.llm.job"
REFINE_LLM_DURABLE = "gpu_search_refine_llm_worker"
REFINE_LLM_RESULT_PREFIX = "search.refine.llm.result"

JOB_TIMEOUT_S = int(os.getenv("WEB_DEEPEN_JOB_TIMEOUT_S", "120"))
RERANK_MODEL = os.getenv("SEARCH_WEB_RERANKER_MODEL", "BAAI/bge-reranker-v2-m3")
HEARTBEAT_PATH = Path(
    os.getenv(
        "WEB_RERANK_WORKER_HEARTBEAT_PATH",
        "/home/smoldocling/apps/pdf/web-rerank-worker.heartbeat",
    )
)

_reranker = None


def _touch_heartbeat() -> None:
    try:
        HEARTBEAT_PATH.write_text(str(time.time()), encoding="utf-8")
    except OSError as exc:
        logger.warning("heartbeat write failed: %s", exc)


def _load_reranker():
    global _reranker
    if _reranker is not None:
        return _reranker
    from FlagEmbedding import FlagReranker

    _reranker = FlagReranker(RERANK_MODEL, use_fp16=True)
    return _reranker


def summarize_ephemeral(data: dict[str, Any]) -> dict[str, Any]:
    """Extractive summarize without resource_id (web deepen)."""
    text = str(data.get("text") or data.get("excerpt_text") or "").strip()
    correlation_id = str(data.get("correlation_id") or "")
    if not text:
        return {
            "v": 1,
            "kind": "web_summarize_result",
            "correlation_id": correlation_id,
            "summary": "",
            "degraded": True,
        }
    try:
        from summarize_worker import summarize_fields_for_job

        fields = summarize_fields_for_job({"excerpt_text": text, **data})
    except Exception:
        logger.exception("web summarize failed")
        fields = {"summary": text[:800], "summary_backend": "truncate_fallback"}
    return {
        "v": 1,
        "kind": "web_summarize_result",
        "correlation_id": correlation_id,
        "summary": fields.get("summary") or fields.get("introduction") or "",
        "introduction": fields.get("introduction"),
        "key_points": fields.get("key_points"),
        "summary_backend": fields.get("summary_backend"),
    }


def rerank_passages(data: dict[str, Any]) -> dict[str, Any]:
    """Score (query, passage) pairs with bge-reranker."""
    correlation_id = str(data.get("correlation_id") or "")
    query = str(data.get("query") or "").strip()
    passages = data.get("passages") if isinstance(data.get("passages"), list) else []
    model = str(data.get("model") or RERANK_MODEL)
    scores: list[dict[str, Any]] = []
    if not query or not passages:
        return {
            "v": 1,
            "kind": "web_rerank_result",
            "correlation_id": correlation_id,
            "model": model,
            "scores": scores,
            "degraded": True,
        }
    pairs = []
    ids: list[str] = []
    for row in passages:
        if not isinstance(row, dict):
            continue
        pid = str(row.get("id") or "")
        text = str(row.get("text") or "").strip()
        if not pid or not text:
            continue
        ids.append(pid)
        pairs.append([query, text[:1500]])
    try:
        reranker = _load_reranker()
        raw_scores = reranker.compute_score(pairs, normalize=True)
        if isinstance(raw_scores, (int, float)):
            raw_scores = [float(raw_scores)]
        for pid, score in zip(ids, raw_scores, strict=False):
            scores.append({"id": pid, "score": float(score)})
        scores.sort(key=lambda r: r["score"], reverse=True)
        degraded = False
    except Exception:
        logger.exception("web rerank failed")
        degraded = True
        scores = [{"id": pid, "score": 0.0} for pid in ids]
    return {
        "v": 1,
        "kind": "web_rerank_result",
        "correlation_id": correlation_id,
        "model": model,
        "scores": scores,
        "degraded": degraded,
    }


class WebDeepenWorker:
    """Pull SEARCH deepen jobs and publish correlation results."""

    def __init__(self) -> None:
        self.nc: Any = None
        self.js: Any = None

    async def connect(self) -> None:
        cfg = NatsConfig()
        self.nc = await nats.connect(
            cfg.connection_url,
            connect_timeout=cfg.connect_timeout,
        )
        self.js = self.nc.jetstream()
        # Never log token-bearing URL.
        logger.info("web deepen worker connected to NATS %s", cfg.url)

    async def _handle(
        self,
        msg: Any,
        *,
        handler: Any,
        result_prefix: str,
    ) -> None:
        try:
            data = json.loads(msg.data.decode("utf-8"))
        except Exception:
            await msg.ack()
            return
        correlation_id = str(data.get("correlation_id") or "")
        try:
            result = handler(data)
            subject = f"{result_prefix}.{correlation_id}" if correlation_id else result_prefix
            await self.js.publish(subject, json.dumps(result).encode("utf-8"))
            await msg.ack()
        except Exception as exc:
            if is_retryable_error(exc):
                await msg.nak()
            else:
                logger.exception("web deepen job failed")
                await msg.ack()

    async def run(self) -> None:
        await self.connect()
        assert self.js is not None
        sum_sub = await ensure_pull_subscribe(
            self.js,
            stream="SEARCH",
            subject=SUMMARIZE_FILTER,
            durable=SUMMARIZE_DURABLE,
        )
        rerank_sub = await ensure_pull_subscribe(
            self.js,
            stream="SEARCH",
            subject=RERANK_FILTER,
            durable=RERANK_DURABLE,
        )
        refine_sub = await ensure_pull_subscribe(
            self.js,
            stream="SEARCH",
            subject=REFINE_LLM_FILTER,
            durable=REFINE_LLM_DURABLE,
        )
        logger.info(
            "web deepen worker listening summarize=%s rerank=%s refine_llm=%s",
            SUMMARIZE_FILTER,
            RERANK_FILTER,
            REFINE_LLM_FILTER,
        )
        while True:
            _touch_heartbeat()
            for sub, handler, prefix in (
                (sum_sub, summarize_ephemeral, SUMMARIZE_RESULT_PREFIX),
                (rerank_sub, rerank_passages, RERANK_RESULT_PREFIX),
                (refine_sub, judge_search_hit, REFINE_LLM_RESULT_PREFIX),
            ):
                try:
                    msgs = await sub.fetch(1, timeout=1)
                except nats.errors.TimeoutError:
                    continue
                except Exception:
                    logger.exception("fetch failed")
                    await asyncio.sleep(1)
                    continue
                for msg in msgs:
                    async with ack_heartbeat(msg, interval_s=30):
                        await self._handle(msg, handler=handler, result_prefix=prefix)


async def main() -> None:
    logging.basicConfig(level=logging.INFO)
    worker = WebDeepenWorker()
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
