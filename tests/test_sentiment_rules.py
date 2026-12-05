import pandas as pd

from pfe.ml.sentiment import categorize_rules, finnhub_to_label


def test_categorize_rules_default_is_autre():
    assert categorize_rules("Nothing relevant in this headline") == "autre"


def test_categorize_rules_macro():
    assert categorize_rules("Fed signals lower inflation ahead") == "macro"


def test_finnhub_to_label_bands():
    out = finnhub_to_label(pd.Series([0.5, -0.5, 0.0]))
    assert out.tolist() == ["positive", "negative", "neutral"]
