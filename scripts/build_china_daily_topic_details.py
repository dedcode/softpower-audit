"""Join a TDM Studio derived export to the current 50 public review references."""
import argparse
import copy
import hashlib
import json
import math
import unicodedata
from pathlib import Path


def normalize_title(value):
    return ''.join(c for c in unicodedata.normalize('NFKC', value).casefold() if c.isalnum())


def checked_weights(values):
    if not isinstance(values, list) or len(values) != 25:
        raise ValueError('Every article must have 25 weights')
    if any(type(v) not in (int, float) or not math.isfinite(v) or not 0 <= v <= 1 for v in values):
        raise ValueError('Invalid topic weight')
    if abs(sum(values) - 1) > 1e-5:
        raise ValueError('Topic weights do not sum to one')
    return values


def enrich(catalog, export, source_hash):
    result = copy.deepcopy(catalog)
    topics = {t['id']: t for t in export['topics']}
    replacements = {a['id']: a for a in export['replacements']}
    if len(topics) != 25 or set(topics) != set(range(1, 26)):
        raise ValueError('Expected 25 model topics')
    if len(export['replacements']) != len(replacements) or len(replacements) != 6:
        raise ValueError('Expected six distinct public replacements')
    count = matched = 0
    model_ids = set()
    for topic in result['topics']:
        details = topics[topic['id']]
        if details['label'] != topic['label']:
            raise ValueError('Topic label/order mismatch')
        for key in ('probability', 'frex'):
            if len(details[key]) != 10 or not all(isinstance(s, str) and s for s in details[key]):
                raise ValueError('Expected ten ranked keywords per topic')
        if not all(math.isfinite(details[key]) for key in ('coherence', 'exclusivity')):
            raise ValueError('Non-finite topic diagnostic')
        topic['keywords'] = {'probability': details['probability'], 'frex': details['frex']}
        topic['diagnostics'] = {'semantic_coherence': details['coherence'], 'exclusivity': details['exclusivity']}
        for article in topic['articles']:
            if article.get('selection_method') == 'topic_fit':
                candidates = replacements[article['id']]['matches']
                if len(candidates) != 1:
                    raise ValueError(f"Replacement needs a unique corpus match: {article['id']}")
                candidate = candidates[0]
                if candidate['date'] != article['date'] or normalize_title(candidate['title']) != normalize_title(article['title']):
                    raise ValueError('Replacement title/date mismatch')
                article['model_doc_id'] = candidate['doc_id']
                article['topic_weights'] = checked_weights(candidate['weights'])
                article['model_match_method'] = 'unique_normalized_title_and_date'
                matched += 1
            else:
                article['model_doc_id'] = article['id']
                article['topic_weights'] = checked_weights(export['weights'][article['id']])
                article['model_match_method'] = 'original_document_id'
                largest = max(range(25), key=lambda i: article['topic_weights'][i]) + 1
                if largest != topic['id']:
                    raise ValueError('Original representative no longer matches its dominant topic')
            model_ids.add(article['model_doc_id'])
            count += 1
    if count != 50 or matched != 6 or len(model_ids) != 50:
        raise ValueError('Expected 50 distinct modeled articles including six replacements')
    result['model'] = {
        'engine': 'R stm', 'topics': 25, 'seed': 20261017, 'prevalence': '~s(year_time)',
        'modeled_articles': 180958, 'version': export['model'],
        'weights_order': 'Topic IDs 1 through 25',
        'precision': 'Saved float32 weights serialized with eight significant digits',
        'retrieved_date': '2026-11-28', 'source_sha256': source_hash,
        'interpretation': 'Estimated topic mixtures of modeled ProQuest article versions, not classification confidence. Public web versions may differ. Topic names are provisional interpretations added after fitting.',
        'keywords': 'Ranked words from the fitted topic distributions, shared across articles. FREX balances frequency and exclusivity. Keywords are not article-specific word attributions.',
    }
    return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('export', type=Path)
    parser.add_argument('--catalog', type=Path, default=Path('docs/china-daily/articles.json'))
    args = parser.parse_args()
    raw = args.export.read_bytes()
    result = enrich(json.loads(args.catalog.read_text()), json.loads(raw), hashlib.sha256(raw).hexdigest())
    args.catalog.write_text(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False) + '\n')
    print('Joined 50 verified 25-topic vectors and 25 keyword dictionaries.')
