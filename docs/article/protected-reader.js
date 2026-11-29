// Full text is fetched only after server authentication. No article text or
// project password is stored in GitHub Pages, localStorage, or static assets.
export function mountProtectedArticle(container, address, article) {
  const base = new URL(address);
  if (base.protocol !== 'https:' && !['localhost', '127.0.0.1'].includes(base.hostname)) {
    throw Error('The private reader requires HTTPS.');
  }
  const key = 'softpower:review-session:' + base.origin;
  let session = null;
  let generation = 0;
  function remember(value) {
    session = value;
    try {
      if (value) sessionStorage.setItem(key, JSON.stringify(value));
      else sessionStorage.removeItem(key);
    } catch { /* The current page still works if tab storage is unavailable. */ }
  }
  function restore() {
    try {
      const value = JSON.parse(sessionStorage.getItem(key));
      session = value && typeof value.token === 'string' && value.expires > Date.now() ? value : null;
    } catch { session = null; }
  }
  function node(tag, text, className) {
    const element = document.createElement(tag);
    if (text) element.textContent = text;
    if (className) element.className = className;
    return element;
  }
  async function request(path, options = {}) {
    const headers = {...options.headers};
    if (session) headers.Authorization = 'Bearer ' + session.token;
    const response = await fetch(new URL(path, base), {...options, headers,
      credentials:'omit', cache:'no-store', referrerPolicy:'no-referrer'});
    const data = await response.json();
    if (!response.ok) {
      if (response.status === 401) remember(null);
      throw Error(data.detail || 'The full-text reader is temporarily unavailable.');
    }
    return data;
  }
  function loginForm(message = '') {
    generation++;
    const heading = node('h2', 'Read the full article here');
    const help = node('p', 'Enter your project password. The article will open on this page.', 'protected-help');
    const form = node('form');
    const label = node('label', 'Project password'); label.htmlFor = 'project-password';
    const input = node('input'); input.id = 'project-password'; input.type = 'password';
    input.required = true; input.maxLength = 256; input.autocomplete = 'current-password';
    const submit = node('button', 'Unlock article', 'secondary'); submit.type = 'submit';
    const fields = node('div', '', 'protected-fields'); fields.append(input, submit);
    const error = node('p', message, 'protected-message'); error.setAttribute('role','status');
    form.append(label, fields);
    form.addEventListener('submit', async event => {
      event.preventDefault(); submit.disabled = true; error.textContent = 'Checking access…';
      try {
        const result = await request('/api/login', {method:'POST', headers:{'Content-Type':'application/json'},
          body:JSON.stringify({password:input.value})});
        if (typeof result.token !== 'string' || !Number.isFinite(result.expires_in)) throw Error('Please reload the reader and try again.');
        remember({token:result.token, expires:Date.now() + result.expires_in * 1000});
        input.value = '';
        await loadText();
      } catch (failure) { error.textContent = failure.message; }
      finally { submit.disabled = false; }
    });
    container.replaceChildren(heading, help, form, error);
  }
  async function loadText() {
    const operation = ++generation;
    container.replaceChildren(node('p', 'Loading the full article…', 'protected-help'));
    try {
      const data = await request('/api/articles/' + encodeURIComponent(article.id));
      if (operation !== generation) return;
      if (data.id !== article.id || data.model_doc_id !== article.model_doc_id || typeof data.text !== 'string') {
        throw Error('The full text does not match this review article.');
      }
      const top = node('div', '', 'protected-heading');
      const signout = node('button', 'Sign out', 'secondary');
      top.append(node('h2', 'Full article'), signout);
      signout.onclick = async () => {
        generation++;
        signout.disabled = true;
        let message = 'Signed out.';
        try { await request('/api/logout', {method:'POST'}); }
        catch { message = 'Signed out in this tab. The server could not confirm session revocation.'; }
        finally { remember(null); loginForm(message); }
      };
      const body = node('div', '', 'article-text protected-text');
      body.append(...data.text.split(/\n\s*\n/).filter(Boolean).map(text => node('p', text)));
      const credit = node('p', data.copyright || 'Copyright China Daily.', 'protected-credit');
      container.replaceChildren(top, body, credit);
    } catch (failure) {
      if (operation !== generation) return;
      loginForm(failure.message);
    }
  }
  window.addEventListener('pagehide', () => { generation++; container.replaceChildren(); });
  window.addEventListener('pageshow', event => {
    if (event.persisted) { restore(); if (session) void loadText(); else loginForm(); }
  });
  restore();
  if (session) void loadText(); else loginForm();
}
