// Full text is fetched only after server authentication. No article text or
// project password is stored in GitHub Pages, localStorage, or static assets.
import {createReviewSession} from '../review-session.js?v=1';

export function mountProtectedArticle(container, address, article) {
  const auth = createReviewSession(address);
  let generation = 0;
  function node(tag, text, className) {
    const element = document.createElement(tag);
    if (text) element.textContent = text;
    if (className) element.className = className;
    return element;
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
        await auth.signIn(input.value);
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
      const data = await auth.request('/api/articles/' + encodeURIComponent(article.id));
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
        try { await auth.signOut(); }
        catch { message = 'Signed out in this tab. The server could not confirm session revocation.'; }
        finally { loginForm(message); }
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
    if (event.persisted) { auth.restore(); if (auth.session) void loadText(); else loginForm(); }
  });
  if (auth.session) void loadText(); else loginForm();
}
