"""Unit tests for search refine LLM judge (no Ollama)."""

from __future__ import annotations

from search_refine_llm_judge import _ollama_base, judge_search_hit, _parse_judge_json


def test_ollama_base_defaults_to_gpu_prod_port(monkeypatch) -> None:
    monkeypatch.delenv("OLLAMA_URL", raising=False)
    monkeypatch.delenv("OLLAMA_API_BASE_URL", raising=False)
    monkeypatch.delenv("OLLAMA_HOST", raising=False)
    monkeypatch.delenv("OLLAMA_PORT", raising=False)
    assert _ollama_base() == "http://127.0.0.1:16942"


def test_parse_judge_json_object() -> None:
    score, note, summary = _parse_judge_json(
        '{"score": 0.82, "note": "on topic", "summary": "About policy."}'
    )
    assert score == 0.82
    assert note == "on topic"
    assert summary == "About policy."


def test_judge_search_hit_missing_fields_degraded() -> None:
    out = judge_search_hit({"correlation_id": "c1"})
    assert out["degraded"] is True
    assert out.get("score") is None


def test_judge_search_hit_mock_ollama(monkeypatch) -> None:
    class _Resp:
        def raise_for_status(self) -> None:
            return None

        def json(self) -> dict:
            return {"message": {"content": '{"score": 0.91, "note": "strong match"}'}}

    class _Client:
        def __init__(self, timeout: float) -> None:
            pass

        def __enter__(self) -> _Client:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def post(self, url: str, json: dict) -> _Resp:
            return _Resp()

    monkeypatch.setattr("search_refine_llm_judge.httpx.Client", _Client)
    out = judge_search_hit(
        {
            "correlation_id": "c2",
            "hit_id": "h1",
            "query": "net zero targets",
            "text": "Company committed to net zero by 2050.",
            "title": "Report",
        }
    )
    assert out["degraded"] is False
    assert out["score"] == 0.91
    assert out["note"] == "strong match"