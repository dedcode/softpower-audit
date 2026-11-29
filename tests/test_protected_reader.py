import hashlib
import json
import sys
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'reader'))
import app as reader


class ProtectedReaderTests(unittest.TestCase):
    def setUp(self):
        reader.sessions.clear()
        reader.attempts.clear()
        self.password = 'test-only-strong-project-password'
        salt = 'ab' * 32
        self.config = {'algorithm': 'pbkdf2_sha256', 'salt': salt, 'iterations': 600000,
                       'hash': hashlib.pbkdf2_hmac('sha256', self.password.encode(), bytes.fromhex(salt), 600000).hex()}
        self.data = {'topics': [{'id': 1, 'label': 'Economics'}], 'articles': [
            {'id': '123', 'title': 'Test title', 'text': 'PRIVATE FULL ARTICLE',
             'model': {'words': ['private model fixture']}}]}
        self.client = TestClient(reader.app, base_url='https://reader.test')
        self.headers = {'Origin': 'https://reader.test'}

    def login(self, password=None):
        with patch.object(reader, 'password_config', return_value=self.config):
            return self.client.post('/api/login', json={'password': password or self.password}, headers=self.headers)

    def test_anonymous_routes_never_read_storage(self):
        with patch.object(reader, 'corpus') as corpus:
            for path in ['/api/catalog', '/api/articles/123', '/static/model/word-probabilities/123.json']:
                response = self.client.get(path)
                self.assertEqual(response.status_code, 401)
                self.assertNotIn('PRIVATE FULL ARTICLE', response.text)
                self.assertIn('no-store', response.headers['cache-control'])
            corpus.assert_not_called()

    def test_login_cookie_and_authenticated_reads(self):
        response = self.login()
        self.assertEqual(response.status_code, 200)
        for flag in ['HttpOnly', 'Secure', 'SameSite=strict', 'Path=/']:
            self.assertIn(flag, response.headers['set-cookie'])
        self.assertNotIn('Domain=', response.headers['set-cookie'])
        with patch.object(reader, 'corpus', return_value=self.data):
            catalog = self.client.get('/api/catalog').json()
            self.assertNotIn('text', catalog['articles'][0])
            self.assertNotIn('model', catalog['articles'][0])
            self.assertEqual(self.client.get('/api/articles/123').json()['text'], 'PRIVATE FULL ARTICLE')
            self.assertEqual(self.client.get('/api/articles/unknown').status_code, 404)
            self.assertEqual(self.client.get('/static/model/word-probabilities/123.json').status_code, 200)

    def test_wrong_password_and_cross_origin_login_rejected(self):
        self.assertEqual(self.login('wrong-password').status_code, 401)
        self.assertNotIn(reader.COOKIE, self.client.cookies)
        with patch.object(reader, 'password_config') as config:
            response = self.client.post('/api/login', json={'password': self.password}, headers={'Origin':'https://attacker.test'})
            self.assertEqual(response.status_code, 403)
            config.assert_not_called()
        self.assertEqual(self.client.post('/api/login', data={'password':self.password}, headers=self.headers).status_code, 415)
        self.assertEqual(self.client.post('/api/login', content='x'*2049, headers={**self.headers,'Content-Type':'application/json'}).status_code, 413)

    def test_logout_revokes_copied_session(self):
        self.login()
        token = self.client.cookies.get(reader.COOKIE)
        self.assertEqual(self.client.post('/api/logout', headers=self.headers).status_code, 200)
        self.client.cookies.set(reader.COOKIE, token)
        self.assertEqual(self.client.get('/api/catalog').status_code, 401)

    def test_expired_and_forged_sessions_rejected(self):
        self.login()
        for key in reader.sessions:
            reader.sessions[key] = time.time() - 1
        self.assertEqual(self.client.get('/api/catalog').status_code, 401)
        self.client.cookies.set(reader.COOKIE, 'forged')
        self.assertEqual(self.client.get('/api/catalog').status_code, 401)

    def test_rate_limit_and_security_headers(self):
        reader.attempts.extend([time.monotonic()] * 20)
        self.assertEqual(self.login().status_code, 429)
        response = self.client.get('/')
        self.assertEqual(response.headers['x-frame-options'], 'DENY')
        self.assertIn("frame-ancestors 'none'", response.headers['content-security-policy'])
        self.assertIn('noindex', response.headers['x-robots-tag'])
        self.assertNotIn('PRIVATE FULL ARTICLE', response.text)

    def test_no_direct_corpus_or_password_asset(self):
        for path in ['/corpus/current.json', '/auth/password.json', '/static/corpus/current.json', '/static/auth/password.json']:
            self.assertEqual(self.client.get(path).status_code, 404)

    def test_github_page_receives_token_without_third_party_cookie(self):
        origin = 'https://djelleldifallah.com'
        with patch.object(reader, 'password_config', return_value=self.config):
            response = self.client.post('/api/login', json={'password':self.password}, headers={'Origin':origin})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.headers['access-control-allow-origin'], origin)
        self.assertNotIn('set-cookie', response.headers)
        token = response.json()['token']
        headers = {'Origin':origin, 'Authorization':'Bearer '+token}
        with patch.object(reader, 'corpus', return_value=self.data):
            self.assertEqual(self.client.get('/api/articles/123', headers=headers).json()['text'], 'PRIVATE FULL ARTICLE')
            denied = self.client.get('/api/articles/123', headers={**headers,'Origin':'https://attacker.test'})
            self.assertEqual(denied.status_code, 403)
            self.assertNotIn('access-control-allow-origin', denied.headers)
        self.assertEqual(self.client.post('/api/logout', headers=headers).status_code, 200)
        self.assertEqual(self.client.get('/api/catalog', headers=headers).status_code, 401)

    def test_cross_origin_preflight_is_limited_to_project_site(self):
        headers = {'Origin':'https://djelleldifallah.com', 'Access-Control-Request-Method':'GET',
                   'Access-Control-Request-Headers':'authorization'}
        self.assertEqual(self.client.options('/api/articles/123',headers=headers).status_code,200)
        self.assertEqual(self.client.options('/api/articles/123',headers={**headers,'Origin':'https://attacker.test'}).status_code,400)


if __name__ == '__main__':
    unittest.main()
