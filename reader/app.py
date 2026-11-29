"""Password-gated article review. Full texts and password hashes stay in private GCS."""
import hashlib
import hmac
import json
import os
import secrets
import threading
import time
from collections import deque
from functools import lru_cache
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from google.cloud import storage

app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
ALLOWED_ORIGINS = os.environ.get('REVIEW_ALLOWED_ORIGINS',
    'https://djelleldifallah.com,https://www.djelleldifallah.com,https://dedcode.github.io').split(',')
app.add_middleware(CORSMiddleware, allow_origins=ALLOWED_ORIGINS,
                   allow_methods=['GET', 'POST'], allow_headers=['Content-Type', 'Authorization'],
                   allow_credentials=False)
STATIC = Path(__file__).with_name('static')
COOKIE = '__Host-review_session'
SESSION_SECONDS = 8 * 3600
sessions = {}
attempts = deque()
lock = threading.Lock()


@app.middleware('http')
async def security_headers(request, call_next):
    response = await call_next(request)
    response.headers.update({
        'Cache-Control': 'no-store, private', 'Pragma': 'no-cache',
        'X-Content-Type-Options': 'nosniff', 'X-Frame-Options': 'DENY',
        'Referrer-Policy': 'no-referrer', 'X-Robots-Tag': 'noindex, nofollow, noarchive',
        'Content-Security-Policy': "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'; object-src 'none'",
        'Permissions-Policy': 'camera=(), microphone=(), geolocation=()',
    })
    return response


@lru_cache(maxsize=1)
def storage_client():
    return storage.Client()


def private_json(name, limit):
    # A local directory is supported only for explicit development/test fixtures.
    local = os.environ.get('REVIEW_LOCAL_DATA')
    if local:
        raw = (Path(local) / name).read_bytes()
    else:
        bucket = os.environ['REVIEW_BUCKET']
        blob = storage_client().bucket(bucket).blob(name)
        blob.reload()
        if blob.size is None or blob.size > limit:
            raise ValueError('Stored data exceeds the reader size limit')
        raw = blob.download_as_bytes(if_generation_match=blob.generation)
    if len(raw) > limit:
        raise ValueError('Stored data exceeds the reader size limit')
    return json.loads(raw)


@lru_cache(maxsize=1)
def password_config():
    result = private_json('auth/password.json', 4096)
    if result['algorithm'] != 'pbkdf2_sha256' or result['iterations'] < 600000:
        raise ValueError('Invalid password configuration')
    return result


@lru_cache(maxsize=1)
def corpus():
    data = private_json('corpus/current.json', 8 * 2**20)
    if len(data['articles']) != 50 or len({a['id'] for a in data['articles']}) != 50:
        raise ValueError('Expected 50 distinct review articles')
    return data


def require_session(request):
    authorization = request.headers.get('authorization')
    if authorization is not None:
        require_origin(request)
        if not authorization.startswith('Bearer '):
            raise HTTPException(401, 'Sign in to read the project articles.')
        token = authorization[7:]
    else:
        token = request.cookies.get(COOKIE, '')
    if not token or len(token) > 100:
        raise HTTPException(401, 'Sign in to read the project articles.')
    digest = hashlib.sha256(token.encode()).hexdigest()
    with lock:
        expires = sessions.get(digest, 0)
        if expires <= time.time():
            sessions.pop(digest, None)
            raise HTTPException(401, 'Sign in to read the project articles.')
    return digest


def require_origin(request):
    # Allow the project pages to use the backend without cross-site cookies.
    origin = request.headers.get('origin', '')
    if origin not in ALLOWED_ORIGINS and origin != str(request.base_url).rstrip('/'):
        raise HTTPException(403, 'Open the sign-in form on the reader website.')


def article_by_id(article_id):
    for article in corpus()['articles']:
        if article['id'] == article_id:
            return article
    raise HTTPException(404, 'Article not found.')


@app.get('/health')
def health():
    return {'status': 'ok'}


@app.get('/')
def home():
    return FileResponse(STATIC / 'index.html')


@app.post('/api/login')
async def login(request: Request):
    require_origin(request)
    if request.headers.get('content-type', '').split(';')[0] != 'application/json':
        raise HTTPException(415, 'Use the reader sign-in form.')
    raw = bytearray()
    async for chunk in request.stream():
        raw.extend(chunk)
        if len(raw) > 2048:
            raise HTTPException(413, 'Sign-in request too large.')
    try:
        password = json.loads(raw).get('password', '')
        if not isinstance(password, str) or not 1 <= len(password) <= 256:
            raise ValueError()
    except (ValueError, AttributeError):
        raise HTTPException(400, 'Enter the project password.')
    with lock:
        now = time.monotonic()
        while attempts and attempts[0] < now - 60:
            attempts.popleft()
        if len(attempts) >= 20:
            raise HTTPException(429, 'Too many sign-in attempts. Try again in one minute.', headers={'Retry-After': '60'})
        attempts.append(now)
    settings = password_config()
    actual = hashlib.pbkdf2_hmac('sha256', password.encode(), bytes.fromhex(settings['salt']), settings['iterations']).hex()
    if not hmac.compare_digest(actual, settings['hash']):
        raise HTTPException(401, 'The project password is incorrect.')
    token = secrets.token_urlsafe(32)
    with lock:
        now = time.time()
        for digest, expires in list(sessions.items()):
            if expires <= now:
                del sessions[digest]
        if len(sessions) >= 500:
            raise HTTPException(503, 'The reader is busy. Please try again later.')
        sessions[hashlib.sha256(token.encode()).hexdigest()] = now + SESSION_SECONDS
    if request.headers.get('origin') in ALLOWED_ORIGINS:
        # GitHub Pages displays the article inline. A short-lived token avoids
        # dependence on third-party cookies, which browsers commonly block.
        response = JSONResponse({'signed_in': True, 'token': token, 'expires_in': SESSION_SECONDS})
    else:
        response = JSONResponse({'signed_in': True})
        response.set_cookie(COOKIE, token, max_age=SESSION_SECONDS, httponly=True,
                            secure=True, samesite='strict', path='/')
    return response


@app.post('/api/logout')
def logout(request: Request):
    require_origin(request)
    digest = require_session(request)
    with lock:
        sessions.pop(digest, None)
    response = JSONResponse({'signed_in': False})
    response.delete_cookie(COOKIE, path='/', secure=True, httponly=True, samesite='strict')
    return response


@app.get('/api/catalog')
def catalog(request: Request):
    require_session(request)
    data = corpus()
    return {'topics': data['topics'], 'articles': [
        {key: value for key, value in article.items() if key not in ('text', 'model')}
        for article in data['articles']]}


@app.get('/api/articles/{article_id}')
def article(article_id: str, request: Request):
    require_session(request)
    return {key: value for key, value in article_by_id(article_id).items() if key != 'model'}


# Register this protected data route before the static-assets mount.
@app.get('/static/model/word-probabilities/{article_id}.json')
def probabilities(article_id: str, request: Request):
    require_session(request)
    return article_by_id(article_id)['model']


app.mount('/static', StaticFiles(directory=STATIC), name='static')
