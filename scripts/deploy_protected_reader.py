"""Deploy the isolated password reader, with private GCS data and scoped identity.

No article text, password, or authentication token enters the public repository
or Cloud Build source. The password verifier is private; plaintext is saved only
to an ignored local owner-readable access file for the project owner.
"""
import argparse
import base64
import hashlib
import json
import os
import secrets
import subprocess
import time
from pathlib import Path

import google.auth
from google.auth.transport.requests import AuthorizedSession, Request
from google.cloud import storage
from google.api_core.exceptions import BadRequest

ROOT = Path(__file__).resolve().parents[1]
PRIVATE = ROOT / 'deployment-private/review'
PROJECT = 'citygraph'
REGION = 'us-central1'
SERVICE = 'softpower-review'
BUCKET = 'citygraph-china-daily-review-1028219320071'
ACCOUNT = f'{SERVICE}-reader@{PROJECT}.iam.gserviceaccount.com'


def check(response):
    if not response.ok:
        raise RuntimeError(f'Cloud operation failed: HTTP {response.status_code}: {response.text[:500]}')
    return response.json()


def deploy():
    data_path = PRIVATE / 'data/corpus/current.json'
    corpus = json.loads(data_path.read_text())
    if len(corpus['articles']) != 50:
        raise ValueError('Prepare all 50 articles before deployment')
    credentials, _ = google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platform'])
    session = AuthorizedSession(credentials)
    account_url = f'https://iam.googleapis.com/v1/projects/{PROJECT}/serviceAccounts/{ACCOUNT}'
    response = session.get(account_url, timeout=30)
    if response.status_code == 404:
        check(session.post(f'https://iam.googleapis.com/v1/projects/{PROJECT}/serviceAccounts',
            json={'accountId': SERVICE + '-reader', 'serviceAccount': {'displayName':'Private China Daily project reader'}}, timeout=30))
    else:
        check(response)
    client = storage.Client(project=PROJECT, credentials=credentials)
    bucket = client.bucket(BUCKET)
    if not bucket.exists():
        bucket.iam_configuration.uniform_bucket_level_access_enabled = True
        bucket.iam_configuration.public_access_prevention = 'enforced'
        bucket = client.create_bucket(bucket, location=REGION)
    bucket.reload()
    if not bucket.iam_configuration.uniform_bucket_level_access_enabled or bucket.iam_configuration.public_access_prevention != 'enforced':
        raise ValueError('The reader bucket must enforce uniform access and public access prevention')
    policy = bucket.get_iam_policy(requested_policy_version=3)
    if any('allUsers' in b['members'] or 'allAuthenticatedUsers' in b['members'] for b in policy.bindings):
        raise ValueError('Unexpected public storage permissions')
    member = 'serviceAccount:' + ACCOUNT
    if not any(b['role'] == 'roles/storage.objectViewer' and member in b['members'] for b in policy.bindings):
        policy.bindings.append({'role':'roles/storage.objectViewer', 'members':{member}})
        for attempt in range(10):
            try:
                bucket.set_iam_policy(policy)
                break
            except BadRequest as error:
                if 'does not exist' not in str(error) or attempt == 9:
                    raise
                # Newly created service identities take time to reach Storage IAM.
                time.sleep(5)
    # Generate once and retain across ordinary redeployments.
    auth_path = PRIVATE / 'data/auth/password.json'
    access_path = PRIVATE / 'access.txt'
    if not auth_path.exists():
        auth_path.parent.mkdir(parents=True, exist_ok=True)
        password = secrets.token_urlsafe(24)
        salt = secrets.token_bytes(32)
        config = {'algorithm':'pbkdf2_sha256', 'iterations':600000, 'salt':salt.hex(),
                  'hash':hashlib.pbkdf2_hmac('sha256',password.encode(),salt,600000).hex()}
        auth_path.write_text(json.dumps(config))
        auth_path.chmod(0o600)
        access_path.write_text('China Daily private project reader\n\nProject password: ' + password + '\n\nShare this password only with the project team.\n')
        access_path.chmod(0o600)
    for name, path in [('corpus/current.json',data_path),('auth/password.json',auth_path)]:
        blob = bucket.blob(name)
        if blob.exists():
            blob.reload()
            if blob.md5_hash == base64.b64encode(hashlib.md5(path.read_bytes()).digest()).decode():
                continue
        blob.cache_control = 'private, no-store'
        blob.upload_from_filename(str(path), content_type='application/json')
    print('Private corpus and password verifier uploaded. Public access prevention is enforced.', flush=True)
    credentials.refresh(Request())
    command = ['/opt/homebrew/share/google-cloud-sdk/bin/gcloud', '--project='+PROJECT,
        'run','deploy',SERVICE,'--source='+str(ROOT/'reader'),'--region='+REGION,
        '--service-account='+ACCOUNT,
        '--build-service-account=projects/citygraph/serviceAccounts/softpower-audit-builder@citygraph.iam.gserviceaccount.com',
        '--allow-unauthenticated','--max=1','--max-instances=1','--min=0','--min-instances=0',
        '--concurrency=8','--cpu=1','--memory=512Mi','--timeout=60',
        '--set-env-vars=GOOGLE_CLOUD_PROJECT='+PROJECT+',REVIEW_BUCKET='+BUCKET,
        '--quiet','--format=json']
    # SDK-supported process environment keeps the short-lived token in memory;
    # the SDK rereads it for each request. Never persist or print credentials.
    env = {**os.environ, 'CLOUDSDK_PYTHON':'/opt/homebrew/bin/python3',
           'CLOUDSDK_AUTH_ACCESS_TOKEN':credentials.token}
    result = subprocess.run(command, text=True, stdout=subprocess.PIPE, env=env)
    if result.returncode:
        raise SystemExit(result.returncode)
    service = json.loads(result.stdout)
    (PRIVATE/'service.json').write_text(json.dumps(service,indent=2))
    url = service['status']['url']
    details = access_path.read_text()
    details = '\n'.join(line for line in details.splitlines() if not line.startswith(('Reader URL:', 'Review pages:', 'Example article:', 'Enter the project password')))
    access_path.write_text(details.rstrip() + '\n\nReview pages: https://djelleldifallah.com/softpower-audit/china-daily/\n'
                          'Example article: https://djelleldifallah.com/softpower-audit/article/?layer=china-daily&id=2859288390\n'
                          'Enter the project password once at the review portal, then open articles in the same tab.\n')
    access_path.chmod(0o600)
    print(json.dumps({'url':url, 'articles':50, 'access_file':str(access_path), 'bucket_public_access':'enforced-deny'}))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--apply', action='store_true')
    if parser.parse_args().apply:
        deploy()
    else:
        print('Use --apply to deploy the protected reader and upload the prepared private corpus.')
