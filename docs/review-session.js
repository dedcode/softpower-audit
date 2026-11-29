// The password is never persisted. Only an expiring, server-validated session
// token is retained in this tab so the portal and article pages share sign-in.
export function createReviewSession(address) {
  const base = new URL(address);
  if (base.protocol !== 'https:' && !['localhost', '127.0.0.1'].includes(base.hostname)) {
    throw Error('The private reader requires HTTPS.');
  }
  const key = 'softpower:review-session:' + base.origin;
  let session = null;
  function remember(value) {
    session = value;
    try {
      if (value) sessionStorage.setItem(key, JSON.stringify(value));
      else sessionStorage.removeItem(key);
    } catch { /* Current-page access still works when browser storage is blocked. */ }
  }
  function restore() {
    try {
      const value = JSON.parse(sessionStorage.getItem(key));
      session = value && typeof value.token === 'string' && value.expires > Date.now() ? value : null;
    } catch { session = null; }
    return session;
  }
  async function request(path, options = {}) {
    if (session && session.expires <= Date.now()) remember(null);
    const headers = {...options.headers};
    if (session) headers.Authorization = 'Bearer ' + session.token;
    const response = await fetch(new URL(path, base), {...options, headers,
      credentials:'omit', cache:'no-store', referrerPolicy:'no-referrer'});
    const data = await response.json();
    if (!response.ok) {
      if (response.status === 401) remember(null);
      const error = Error(data.detail || 'The full-text reader is temporarily unavailable.');
      error.status = response.status;
      throw error;
    }
    return data;
  }
  async function signIn(password) {
    const result = await request('/api/login', {method:'POST', headers:{'Content-Type':'application/json'},
      body:JSON.stringify({password})});
    if (typeof result.token !== 'string' || !Number.isFinite(result.expires_in)) throw Error('Please reload and try again.');
    remember({token:result.token, expires:Date.now() + result.expires_in * 1000});
  }
  async function signOut() {
    try { await request('/api/logout', {method:'POST'}); }
    finally { remember(null); }
  }
  restore();
  return {request, signIn, signOut, restore, clear:() => remember(null), get session() { return session; }};
}
