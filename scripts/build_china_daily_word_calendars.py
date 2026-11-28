"""Validate a TDM STM export and publish per-article numerical calendar data.

Usage: python3 scripts/build_china_daily_word_calendars.py /path/to/article_model_word_distributions.json
Only model outputs are written. Article text and signed download URLs are excluded.
"""
import argparse
import hashlib
import json
import math
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def require(condition, message):
    if not condition:
        raise ValueError(message)


def build(export_path):
    raw = export_path.read_bytes()
    export = json.loads(raw)
    catalog = json.loads((ROOT / "docs/china-daily/articles.json").read_text())
    articles = [a for t in catalog["topics"] for a in t["articles"]]
    samples = {a["model_doc_id"]: a for a in export["articles"]}
    require(export["topic_count"] == 25 and export["vocabulary_size"] == 30000
            and export["top_n"] == 140, "Unexpected model dimensions")
    require(len(articles) == len(samples) == len(export["articles"]) == 50,
            "Expected exactly 50 unique model records")
    require(len({a["id"] for a in articles}) == 50, "Duplicate review article IDs")
    require(set(samples) == {a["model_doc_id"] for a in articles}, "Model records do not match review articles")
    payloads = {}
    max_error = 0
    for article in articles:
        require(re.fullmatch(r"[A-Za-z0-9_-]+", article["id"]), "Unsafe article ID")
        sample = samples[article["model_doc_id"]]
        theta = sample["theta"]
        require(len(theta) == len(article["topic_weights"]) == 25, "Incomplete topic mixture")
        require(all(math.isfinite(t) and 0 <= t <= 1 for t in theta), "Invalid topic weight")
        require(abs(math.fsum(theta) - 1) < 1e-6, "Topic weights do not sum to one")
        require(max(abs(x - y) for x, y in zip(theta, article["topic_weights"])) < 1e-7,
                f"Topic mixture does not match article {article['id']}")
        require(abs(sample["full_distribution_sum"] - 1) < 1e-6, "Full distribution is not normalized")
        words = sample["words"]
        require(len(words) == len({w["word"] for w in words}) == 140, "Expected 140 unique words")
        require(all(math.isfinite(w["probability"]) and 0 < w["probability"] < 1 for w in words),
                "Invalid word probability")
        require(all(a["probability"] >= b["probability"] for a, b in zip(words, words[1:])),
                "Words must be the exported probability ranking")
        mass = math.fsum(w["probability"] for w in words)
        require(abs(mass - sample["displayed_probability_mass"]) < 1e-10, "Displayed mass mismatch")
        require(abs(mass + sample["other_words_mass"] - 1) < 1e-6, "Remaining mass mismatch")
        clean_words = []
        for word in words:
            beta = word["topic_probabilities"]
            require(len(beta) == 25 and all(math.isfinite(p) and 0 <= p <= 1 for p in beta),
                    "Invalid topic-word probabilities")
            error = abs(math.fsum(t * p for t, p in zip(theta, beta)) - word["probability"])
            require(error < 1e-10, "Word probability does not equal theta times beta")
            max_error = max(max_error, error)
            clean_words.append({"word": word["word"], "probability": word["probability"],
                                "topic_probabilities": beta})
        # Explicit field allowlist prevents article text or download credentials being published.
        payloads[article["id"]] = {
            "schema_version": 1, "article_id": article["id"], "model_doc_id": sample["model_doc_id"],
            "model": export["model"], "distribution": export["distribution"],
            "vocabulary_size": export["vocabulary_size"], "topic_count": export["topic_count"],
            "theta": theta, "full_distribution_sum": sample["full_distribution_sum"],
            "displayed_probability_mass": sample["displayed_probability_mass"],
            "other_words_mass": sample["other_words_mass"], "words": clean_words,
        }
    # Validate the entire batch before replacing any public file.
    destination = ROOT / "docs/china-daily/word-probabilities"
    destination.mkdir(parents=True, exist_ok=True)
    for article_id, payload in payloads.items():
        (destination / f"{article_id}.json").write_text(json.dumps(payload, separators=(",", ":"), allow_nan=False) + "\n")
    manifest = {"schema_version": 1, "model": export["model"], "distribution": export["distribution"],
                "source_sha256": hashlib.sha256(raw).hexdigest(), "vocabulary_size": 30000,
                "topic_count": 25, "words_per_article": 140, "article_ids": list(payloads),
                "max_reconstruction_error": max_error}
    (destination / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(f"Validated 50 articles and 7,000 word probabilities; maximum theta × beta error: {max_error:.3g}")
    print(f"Wrote {sum(p.stat().st_size for p in destination.glob('*.json')):,} bytes to {destination}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("export", type=Path)
    build(parser.parse_args().export)
