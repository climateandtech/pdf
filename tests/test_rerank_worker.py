"""Unit tests for GPU web deepen rerank helpers (no model load)."""

from __future__ import annotations

from rerank_worker import rerank_passages, summarize_ephemeral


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
