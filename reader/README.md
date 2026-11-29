# Private China Daily project reader

This isolated Cloud Run service supplies full text directly to the public GitHub
Pages article view, without navigation away from that page. Reviewers sign in
once at the China Daily portal, then follow article links in the same tab without
entering the password again. Direct article links offer the same sign-in as a
fallback. The inline reader
uses an eight-hour, server-validated random bearer token in tab sessionStorage
(never the password). It works without third-party cookies. CORS and sign-in
origins are restricted to the project domains. Article text is inserted as text
nodes, not executable HTML. A token can be used by scripts on the same origin,
so keep the GitHub site free of untrusted scripts. Logout revokes the server
session and clears the tab token and article text; back/forward restores access
only after another server check.

The service also retains a same-origin reader UI for local testing.
Its source and UI assets contain no full article text and no password. The current
50 full texts, matching article IDs, topic metadata, and original model values
are stored in a dedicated private GCS bucket with public access prevention and
uniform bucket access. The service identity can only read this bucket and has
no project-wide role grants.

Every article, catalog, and word-probability request requires a random server-side
session. Sign-in checks a salted PBKDF2-SHA256 password verifier (600,000 iterations).
The plaintext project password remains in the owner's ignored local access file.
The standalone UI's cookies are host-only, Secure, HttpOnly, SameSite Strict, and
expire after eight hours. Logout revokes the session immediately; a service restart also ends sessions.
Responses use no-store headers. Login/logout require same-origin requests; login
accepts bounded JSON and has a global 20-attempt/minute limit.

Run one worker and at most one instance, as configured by the deployment script:
session state and rate limits are per process. A shared password grants access to
anyone who receives it; this is project-password access, not institutional SSO.
There is no offline download or anonymous full-text route.

Prepare and deploy with a Python environment containing the reader requirements,
Google authentication, requests, and Beautiful Soup:

```sh
python scripts/prepare_protected_reader.py /path/to/china_daily_2015_2025
python tests/test_protected_reader.py
python scripts/deploy_protected_reader.py --apply
```

The preparation script checks document IDs for the 44 saved articles, matches
publisher titles for the six replacements, follows only same-article pagination,
and checks every article against its existing model record. Source text and
deployment metadata go into ignored `deployment-private/review/`.

The calendar JS/CSS and notices in `static/model/` are copies of the existing
public calendar build under `docs/china-daily/`. Refresh these after changing
the calendar component. Model JSON is served only by the protected route.

For local QA, set `REVIEW_LOCAL_DATA` to a directory containing `corpus/current.json`
and `auth/password.json`; never point production at this setting. To rotate the
password, replace its private verifier and owner's access file, then redeploy
to clear cached settings and existing sessions. Never commit either file.
