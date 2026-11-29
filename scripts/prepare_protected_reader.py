"""Assemble the current 50 review articles in ignored, private deployment storage."""
import argparse
import hashlib
import json
import re
import unicodedata
from pathlib import Path
from urllib.parse import urljoin, urlparse

import requests
from bs4 import BeautifulSoup

ROOT = Path(__file__).resolve().parents[1]


def normalize(value):
    return re.sub(r'\W+', '', unicodedata.normalize('NFKD', value).lower())


def main(source):
    catalog = json.loads((ROOT / 'docs/china-daily/articles.json').read_text())
    files = {re.search(r'article_\d+_(.+)\.txt$', p.name).group(1): p
             for p in (source / 'china_daily_50_articles_text').rglob('*.txt')}
    html_dir = source / 'protected_reader_sources'
    articles = []
    source_counts = {'saved_full_text': 0, 'publisher_replacement': 0}
    for topic in catalog['topics']:
        for article in topic['articles']:
            model = json.loads((ROOT / 'docs/china-daily/word-probabilities' / (article['id'] + '.json')).read_text())
            if article['model_doc_id'] in files:
                raw = files[article['model_doc_id']].read_text()
                if not re.search(r'ProQuest\s*document ID:\s*' + re.escape(article['model_doc_id']) + r'\b', raw):
                    raise ValueError('Saved article identifier mismatch')
                text = raw.split('Full text:', 1)[1]
                text = re.split(r'\n(?:Subject|Business indexing term|People|Company / organization|Location|Title|Publication title|Publication year|Publication date|Document type|Copyright):', text, maxsplit=1)[0].strip()
                text = '\n\n'.join(line.strip() for line in text.splitlines() if line.strip())
                author_match = re.search(r'^Author:\s*(.+)$', raw, re.M)
                copyright_match = re.search(r'^Copyright:\s*(.+)$', raw, re.M)
                author = author_match.group(1) if author_match else ''
                copyright_notice = copyright_match.group(1) if copyright_match else 'Copyright China Daily.'
                source_kind = 'saved_full_text'
                source_hash = hashlib.sha256(raw.encode()).hexdigest()
            else:
                pages, visited = [], set()
                page_url = article['url']
                while page_url:
                    if page_url in visited or len(visited) >= 8:
                        raise ValueError('Unexpected article pagination')
                    visited.add(page_url)
                    if len(visited) == 1:
                        html = (html_dir / (article['id'] + '.html')).read_text()
                    else:
                        cached_page = html_dir / (article['id'] + f'-page{len(visited)}.html')
                        if cached_page.exists():
                            html = cached_page.read_text()
                        else:
                            response = requests.get(page_url, timeout=40)
                            response.raise_for_status()
                            html = response.text
                            cached_page.write_text(html)
                    soup = BeautifulSoup(html, 'html.parser')
                    title = soup.find('h1')
                    if not title or normalize(title.get_text(' ', strip=True)) != normalize(article['title']):
                        raise ValueError('Publisher title mismatch: ' + article['id'])
                    content = soup.select_one('#Content')
                    if content is None:
                        raise ValueError('Missing publisher article body')
                    paragraphs = [p.get_text(' ', strip=True) for p in content.find_all('p')]
                    pages.append('\n\n'.join(p for p in paragraphs if p))
                    next_link = next((a for a in soup.select('a[href]') if a.get_text(' ', strip=True).lower() in ('next', 'next page')), None)
                    page_url = urljoin(page_url, next_link['href']) if next_link else None
                    if page_url and (urlparse(page_url).hostname != urlparse(article['url']).hostname
                                     or article['id'] not in urlparse(page_url).path):
                        raise ValueError('Pagination left the selected article')
                text = '\n\n'.join(pages)
                author = ''
                copyright_notice = 'Copyright China Daily. Source: ' + article['url']
                source_kind = 'publisher_replacement'
                source_hash = hashlib.sha256(text.encode()).hexdigest()
            if len(text.split()) < 100 or len(text) > 150000:
                raise ValueError('Unexpected full-text length: ' + article['id'])
            if model['model_doc_id'] != article['model_doc_id']:
                raise ValueError('Model article mismatch')
            source_counts[source_kind] += 1
            articles.append({**{key: article[key] for key in ['id', 'title', 'date', 'url', 'model_doc_id', 'topic_weights']},
                'topic_id': topic['id'], 'topic_label': topic['label'], 'author': author,
                'copyright': copyright_notice, 'text': text, 'model': model,
                'source_kind': source_kind, 'source_sha256': source_hash})
    if len(articles) != 50 or len({a['id'] for a in articles}) != 50:
        raise ValueError('Expected exactly the current 50 articles')
    destination = ROOT / 'deployment-private/review/data/corpus'
    destination.mkdir(parents=True, exist_ok=True)
    payload = {'topics': [{'id': t['id'], 'label': t['label']} for t in catalog['topics']], 'articles': articles}
    output = destination / 'current.json'
    output.write_text(json.dumps(payload, ensure_ascii=False, separators=(',', ':')))
    output.chmod(0o600)
    print(json.dumps({'articles': len(articles), 'sources': source_counts,
                      'word_counts': [len(a['text'].split()) for a in articles], 'bytes': output.stat().st_size}))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('source', type=Path)
    main(parser.parse_args().source)
