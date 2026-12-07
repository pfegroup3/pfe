from unittest.mock import patch

import pytest

from pfe.ml.sentiment import FinBertScorer


class _FakePipe:
    def __call__(self, texts):
        return [
            [
                {"label": "Positive", "score": 0.7},
                {"label": "Negative", "score": 0.1},
                {"label": "Neutral", "score": 0.2},
            ]
            for _ in texts
        ]


def test_score_computes_positive_minus_negative():
    with patch.object(FinBertScorer, "pipe", _FakePipe(), create=True):
        scorer = FinBertScorer.__new__(FinBertScorer)  # évite le chargement du modèle
        out = scorer.score(["Strong results", "Weak outlook"])
    assert len(out) == 2
    assert out["sentiment_score"].iloc[0] == pytest.approx(0.6)
