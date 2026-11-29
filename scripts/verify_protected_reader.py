"""Verify the deployed reader without printing passwords, sessions, or article text."""
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
PRIVATE = ROOT / 'deployment-private/review'
ORIGIN = 'https://djelleldifallah.com'


def main():
    service = json.loads((PRIVATE / 'service.json').read_text())
    base = service['status']['url']
    corpus = json.loads((PRIVATE / 'data/corpus/current.json').read_text())
    password = next(line.split(': ', 1)[1] for line in (PRIVATE / 'access.txt').read_text().splitlines()
                    if line.startswith('Project password: '))
    sample_id = corpus['articles'][0]['id']
    denied = 0
    for path in ['/api/catalog', '/api/articles/' + sample_id, '/static/model/word-probabilities/' + sample_id + '.json']:
        response = requests.get(base + path, headers={'Origin':ORIGIN}, timeout=30)
        assert response.status_code == 401, (path, response.status_code)
        assert 'no-store' in response.headers['Cache-Control']
        denied += 1
    blocked_origin = requests.post(base + '/api/login', headers={'Origin':'https://untrusted.example'},
                                   json={'password':'invalid'}, timeout=30)
    assert blocked_origin.status_code == 403
    assert 'Access-Control-Allow-Origin' not in blocked_origin.headers
    login = requests.post(base + '/api/login', headers={'Origin':ORIGIN}, json={'password':password}, timeout=30)
    assert login.status_code == 200, login.status_code
    assert login.headers['Access-Control-Allow-Origin'] == ORIGIN
    assert 'Set-Cookie' not in login.headers
    token = login.json()['token']
    headers = {'Origin':ORIGIN, 'Authorization':'Bearer ' + token}
    try:
        catalog = requests.get(base + '/api/catalog', headers=headers, timeout=30).json()
        assert len(catalog['articles']) == 50 and all('text' not in a for a in catalog['articles'])
        def verify(article):
            response = requests.get(base + '/api/articles/' + article['id'], headers=headers, timeout=30)
            assert response.status_code == 200, (article['id'], response.status_code)
            data = response.json()
            assert data['id'] == article['id'] and data['model_doc_id'] == article['model_doc_id']
            assert data['text'] == article['text'] and data['title'] == article['title']
            assert 'no-store' in response.headers['Cache-Control']
            model = requests.get(base + '/static/model/word-probabilities/' + article['id'] + '.json', headers=headers, timeout=30)
            assert model.status_code == 200 and model.json() == article['model']
            return article['id']
        with ThreadPoolExecutor(max_workers=4) as pool:
            verified = list(pool.map(verify, corpus['articles']))
        object_url = 'https://storage.googleapis.com/citygraph-china-daily-review-1028219320071/corpus/current.json'
        with requests.get(object_url, timeout=30, stream=True) as response:
            assert response.status_code in (401, 403), 'Anonymous bucket access must be denied'
    finally:
        logout = requests.post(base + '/api/logout', headers=headers, timeout=30)
        assert logout.status_code == 200, logout.status_code
    assert requests.get(base + '/api/catalog', headers=headers, timeout=30).status_code == 401
    result = {'articles_verified':len(verified), 'model_records_verified':len(verified),
              'anonymous_routes_denied':denied, 'anonymous_storage_denied':True,
              'untrusted_origin_denied':True, 'logout_revokes_session':True,
              'github_pages_origin_allowed':True, 'third_party_cookie_required':False}
    (PRIVATE / 'verification.json').write_text(json.dumps(result,indent=2) + '\n')
    print(json.dumps(result))


if __name__ == '__main__':
    main()
