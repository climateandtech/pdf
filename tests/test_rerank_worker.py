"""Unit tests for GPU web deepen rerank helpers (no model load)."""

from __future__ import annotations

import asyncio
from unittest.mock import MagicMock

from rerank_worker import WebDeepenWorker, rerank_passages, summarize_ephemeral


def test_summarize_ephemeral_empty() -> None:
    out = summarize_ephemeral({"correlation_id": "c1"})
    assert out["correlation_id"] == "c1"
    assert out.get("degraded") is True


def test_rerank_passages_empty() -> None:
    out = rerank_passages({"correlation_id": "c2", "query": "q", "passages": []})
    assert out["scores"] == []
    assert out.get("degraded") is True


def test_rerank_passages_mock_model(monkeypatch) -> None:
    class _Fake:
        def compute_score(self, pairs, normalize=True):
            return [0.9, 0.1]

    monkeypatch.setattr("rerank_worker._load_reranker", lambda: _Fake())
    out = rerank_passages(
        {
            "correlation_id": "c3",
            "query": "climate",
            "passages": [
                {"id": "u1", "text": "good"},
                {"id": "u2", "text": "bad"},
            ],
        }
    )
    assert out["scores"][0]["id"] == "u1"
    assert out["scores"][0]["score"] == 0.9


def test_connect_uses_nats_config_connection_url(monkeypatch) -> None:
    """Belief: worker uses NatsConfig().connection_url (token-aware), not from_env."""
    cfg = MagicMock()
    cfg.connection_url = "nats://token@host:4223"
    cfg.connect_timeout = 10
    cfg.url = "nats://host:4223"
    monkeypatch.setattr("rerank_worker.NatsConfig", lambda: cfg)
    connected: dict[str, object] = {}

    async def _connect(url: str, connect_timeout: int = 10):
        connected["url"] = url
        connected["timeout"] = connect_timeout
        nc = MagicMock()
        nc.jetstream.return_value = MagicMock()
        return nc

    monkeypatch.setattr("rerank_worker.nats.connect", _connect)

    import asyncio

    worker = WebDeepenWorker()
    asyncio.run(worker.connect())
    assert connected["url"] == "nats://token@host:4223"
    assert connected["timeout"] == 10
