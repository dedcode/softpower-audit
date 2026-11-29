import {mountWordCalendar} from './model/word-calendar.js';
const $ = id => document.getElementById(id);
let catalog, currentIndex = 0, sequence = 0;
async function api(path, options = {}) {
  const response = await fetch(path, {cache:'no-store', credentials:'same-origin', ...options});
  const data = await response.json();
  if (!response.ok) {
    if (response.status === 401) showSignIn();
    throw Error(data.detail || 'The reader could not complete this request.');
  }
  return data;
}
function showSignIn() {
  sequence++;
  catalog = null;
  $('workspace').hidden = true;
  $('article').hidden = true;
  $('article-text').replaceChildren();
  $('article-word-calendar').replaceChildren();
  $('title').textContent = '';
  $('article-select').replaceChildren();
  $('logout').hidden = true;
  $('signin').hidden = false;
  $('status').hidden = true;
  document.title = 'China Daily · Project reader';
}
async function openArticle(index) {
  const operation = ++sequence;
  currentIndex = index;
  const metadata = catalog.articles[index];
  $('article').hidden = true;
  $('article-text').replaceChildren();
  $('status').hidden = false;
  $('status').textContent = 'Loading article…';
  $('article-select').value = metadata.id;
  $('position').textContent = `${index + 1} of ${catalog.articles.length}`;
  $('previous').disabled = index === 0;
  $('next').disabled = index === catalog.articles.length - 1;
  try {
    const article = await api('/api/articles/' + encodeURIComponent(metadata.id));
    if (operation !== sequence) return;
    history.replaceState(null, '', '/?id=' + encodeURIComponent(article.id));
    document.title = article.title + ' · Project reader';
    $('topic').textContent = `Topic ${article.topic_id} · ${article.topic_label}`;
    $('title').textContent = article.title;
    $('metadata').textContent = [article.author, 'China Daily', article.date].filter(Boolean).join(' · ');
    $('source').href = article.url;
    $('public-review').href = 'https://djelleldifallah.com/softpower-audit/article/?layer=china-daily&id=' + encodeURIComponent(article.id);
    $('article-text').replaceChildren(...article.text.split(/\n\s*\n/).filter(Boolean).map(text => {
      const p = document.createElement('p'); p.textContent = text; return p;
    }));
    $('copyright').textContent = article.copyright;
    // A new root prevents stale calendar state when moving between articles.
    const calendar = document.createElement('section');
    calendar.id = 'article-word-calendar'; calendar.className = 'article-word-calendar';
    calendar.setAttribute('aria-label', 'Article word probabilities');
    $('article-word-calendar').replaceWith(calendar);
    $('article').hidden = false;
    $('status').hidden = true;
    await mountWordCalendar(calendar, catalog, article);
  } catch(error) {
    if (operation !== sequence) return;
    $('status').hidden = false; $('status').textContent = error.message;
  }
}
async function start() {
  try {
    catalog = await api('/api/catalog');
    $('signin').hidden = true; $('logout').hidden = false; $('workspace').hidden = false;
    $('article-select').replaceChildren();
    for (const topic of catalog.topics) {
      const group = document.createElement('optgroup'); group.label = `Topic ${topic.id} · ${topic.label}`;
      for (const article of catalog.articles.filter(a => a.topic_id === topic.id)) {
        const option = document.createElement('option'); option.value = article.id; option.textContent = article.title; group.append(option);
      }
      $('article-select').append(group);
    }
    const requested = new URLSearchParams(location.search).get('id');
    await openArticle(Math.max(0, catalog.articles.findIndex(a => a.id === requested)));
  } catch(error) {
    if (catalog) { $('status').hidden = false; $('status').textContent = error.message; }
    else if ($('signin').hidden) { $('status').textContent = 'The reader is unavailable. Please reload to try again.'; }
  }
}
$('login-form').addEventListener('submit', async event => {
  event.preventDefault(); $('login-error').textContent = '';
  const button = event.submitter; button.disabled = true;
  try {
    await api('/api/login', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({password:$('password').value})});
    $('password').value = ''; await start();
  } catch(error) { $('login-error').textContent = error.message; }
  finally { button.disabled = false; }
});
$('logout').onclick = async () => {
  try { await api('/api/logout', {method:'POST'}); showSignIn(); }
  catch(error) { $('status').hidden = false; $('status').textContent = error.message; }
};
$('article-select').onchange = () => openArticle(catalog.articles.findIndex(a => a.id === $('article-select').value));
$('previous').onclick = () => openArticle(currentIndex - 1);
$('next').onclick = () => openArticle(currentIndex + 1);
window.addEventListener('pageshow', event => { if (event.persisted) location.reload(); });
start();
