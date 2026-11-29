import {createReviewSession} from '../review-session.js?v=1';
import {startReview} from './review.js?v=6';

const $ = id => document.getElementById(id);
const access = $('portal-access');
const content = $('review-content');
const form = $('portal-login-form');
const message = $('portal-message');
const signout = $('portal-signout');
const retry = $('portal-access-retry');
let auth;

function lock(text = '') {
  content.hidden = true; signout.hidden = true; access.hidden = false;
  form.hidden = false; retry.hidden = true; message.textContent = text;
}
async function unlock() {
  access.hidden = true; content.hidden = false; signout.hidden = false;
  form.reset(); message.textContent = ''; retry.hidden = true;
  await startReview();
}
async function checkAccess() {
  content.hidden = true; signout.hidden = true; access.hidden = false;
  form.hidden = true; retry.hidden = true; message.textContent = 'Checking access…';
  auth.restore();
  if (!auth.session) { lock(); return; }
  try { await auth.request('/api/catalog'); await unlock(); }
  catch (error) {
    if (error.status === 401) lock('Please sign in to continue.');
    else { message.textContent = 'Could not check access. Please try again.'; retry.hidden = false; }
  }
}

try {
  auth = createReviewSession(window.AUDIT_CONFIG.reader);
  form.addEventListener('submit', async event => {
    event.preventDefault(); const submit = event.submitter;
    submit.disabled = true; message.textContent = 'Signing in…';
    try { await auth.signIn($('portal-password').value); await unlock(); }
    catch (error) { message.textContent = error.message; }
    finally { submit.disabled = false; }
  });
  signout.onclick = async () => {
    signout.disabled = true;
    try { await auth.signOut(); lock('Signed out.'); }
    catch { lock('Signed out in this tab. The server could not confirm session revocation.'); }
    finally { signout.disabled = false; }
  };
  retry.onclick = checkAccess;
  window.addEventListener('pagehide', () => { content.hidden = true; signout.hidden = true; });
  window.addEventListener('pageshow', event => { if (event.persisted) void checkAccess(); });
  void checkAccess();
} catch {
  message.textContent = 'The project sign-in could not load. Please reload this page.';
}
