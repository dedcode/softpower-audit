"""Attach verified STM word probabilities without renormalizing the top words."""
import argparse
import copy
import hashlib
import json
import math
from pathlib import Path


def attach(catalog, source, source_hash):
    if source['distribution'] != 'P(word | topic)' or source['shared_across_articles'] is not True:
        raise ValueError('Expected shared topic-word distributions')
    vocab_size, top_n = source['vocabulary_size'], source['top_n']
    if type(vocab_size) is not int or vocab_size <= top_n or top_n != 20:
        raise ValueError('Unexpected vocabulary or exported word count')
    lookup = {t['id']: t for t in source['topics']}
    if len(source['topics']) != 25 or set(lookup) != set(range(1, 26)):
        raise ValueError('Expected one word distribution per topic')
    result = copy.deepcopy(catalog)
    for topic in result['topics']:
        row = lookup[topic['id']]
        words, frex = row['top_words'], row['frex_words']
        if len(words) != top_n or len({w['word'] for w in words}) != top_n:
            raise ValueError('Invalid top-word list')
        for word in words + frex:
            p = word['probability']
            if not isinstance(word['word'], str) or not word['word'] or type(p) not in (int, float) or not math.isfinite(p) or not 0 <= p <= 1:
                raise ValueError('Invalid word probability')
        if any(a['probability'] < b['probability'] for a, b in zip(words, words[1:])):
            raise ValueError('Top words are not ranked by probability')
        if [w['word'] for w in words[:10]] != topic['keywords']['probability'] or [w['word'] for w in frex] != topic['keywords']['frex']:
            raise ValueError('Keyword identities do not match the existing model')
        top_mass, other_mass = row['top_words_mass'], row['other_words_mass']
        if not 0 <= top_mass <= 1 or not 0 <= other_mass <= 1:
            raise ValueError('Invalid probability mass')
        if abs(sum(w['probability'] for w in words) - top_mass) > 1e-12 or abs(top_mass + other_mass - 1) > 1e-12:
            raise ValueError('Word probabilities and remaining mass disagree')
        top_lookup = {w['word']: w['probability'] for w in words}
        for word in frex:
            if word['word'] in top_lookup and abs(top_lookup[word['word']] - word['probability']) > 1e-12:
                raise ValueError('FREX and probability-word values disagree')
        topic['word_distribution'] = {k: row[k] for k in ('top_words', 'top_words_mass', 'other_words_mass', 'frex_words')}
    result['model']['vocabulary_size'] = vocab_size
    result['model']['word_probability_export'] = {
        'source_sha256': source_hash, 'distribution': source['distribution'], 'top_n': top_n,
        'shared_across_articles': True,
        'interpretation': source['interpretation'],
        'source': 'exp(stm_model_provisional.rds$beta$logbeta[[1]])',
    }
    return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('export', type=Path)
    parser.add_argument('--catalog', type=Path, default=Path('docs/china-daily/articles.json'))
    args = parser.parse_args()
    raw = args.export.read_bytes()
    result = attach(json.loads(args.catalog.read_text()), json.loads(raw), hashlib.sha256(raw).hexdigest())
    args.catalog.write_text(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False) + '\n')
    print('Attached 25 topic-word distributions: 20 top words plus remaining probability mass per topic.')
