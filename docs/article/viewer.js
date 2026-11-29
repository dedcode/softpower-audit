'use strict';
const $ = id => document.getElementById(id);
const params = new URLSearchParams(location.search);
const chinaDaily = params.get('layer') === 'china-daily';
const country = params.get('country') || 'KE';
const url = params.get('url') || '';
const backParams = new URLSearchParams(params.get('back') || '');
const back = new URL(chinaDaily ? '../china-daily/' : '../', location.href);

if (chinaDaily) {
  if (/^(?:[1-9]|1\d|2[0-5])$/.test(backParams.get('topic') || '')) {
    back.searchParams.set('topic', backParams.get('topic'));
  }
  $('article-kind').textContent = 'CHINA DAILY TOPIC REVIEW';
  $('back').textContent = '← Back to topics';
} else {
  for (const key of ['country', 'source', 'start', 'end', 'mode', 'country-source', 'place', 'downloaded']) {
    if (backParams.has(key)) back.searchParams.set(key, backParams.get(key));
  }
  back.searchParams.set('country', country);
}
$('back').href = back.href;

function safeURL(value) {
  try {
    const parsed = new URL(value);
    return ['http:', 'https:'].includes(parsed.protocol) && !parsed.username && !parsed.password ? parsed.href : null;
  } catch {
    return null;
  }
}

function dateLabel(value) {
  return new Date(value).toLocaleDateString('en-GB', {day: 'numeric', month: 'short', year: 'numeric', timeZone: 'UTC'});
}

async function loadChinaDailyReference() {
  const response = await fetch('../china-daily/articles.json?v=5');
  if (!response.ok) throw Error('The China Daily review could not be loaded.');
  const catalog = await response.json();
  const topic = catalog.topics.find(item => item.articles.some(article => article.id === params.get('id')));
  if (!topic) throw Error('Choose an article from the China Daily topic review.');
  const article = topic.articles.find(item => item.id === params.get('id'));
  const original = safeURL(article.url);
  if (!original) throw Error('The article source link is unavailable.');

  $('outlet').textContent = catalog.publication;
  $('quality').hidden = true;
  $('collected').textContent = 'Published ' + dateLabel(article.date + 'T00:00:00Z');
  $('title').textContent = article.title;
  document.title = article.title + ' · China Daily topic review';
  $('original').href = original;
  $('original').textContent = 'Read on China Daily ↗';
  const topicLink = document.createElement('a');
  const topicURL = new URL('../china-daily/', location.href);
  topicURL.searchParams.set('topic', topic.id);
  topicLink.href = topicURL.href;
  topicLink.textContent = 'Topic ' + topic.id + ' · ' + topic.label;
  $('topic-reference').replaceChildren(topicLink);
  $('topic-reference').hidden = false;
  $('text').classList.add('reference-text');
  $('text').textContent = article.selection_method === 'topic_fit'
    ? 'Selected for topic fit and matched to a modeled article by normalized title and publication date. The weights below come from that saved model record.'
    : window.AUDIT_CONFIG.reader
      ? 'Unlock the full article below to review its provisional topic label.'
      : 'Read the original China Daily article to review this provisional topic label.';
  const modelDetails = $('topic-model-details');
  const modelHeading = document.createElement('h2');
  modelHeading.textContent = 'Topics and their defining words';
  const help = document.createElement('p');
  help.className = 'topic-help';
  help.textContent = 'A topic is a probability distribution over words. Inspect those probabilities below, starting with this article’s leading topic. Word probabilities define the topic across all articles; the article’s topic weights show how much of each topic the model assigns to this article.';
  const wordsHeading = document.createElement('h2');
  wordsHeading.textContent = 'Keywords for review topic ' + topic.id;
  const disclosure = document.createElement('details');
  disclosure.className = 'model-details-disclosure';
  const summary = document.createElement('summary');
  summary.textContent = 'Explore topic weights and topic-level word distributions';
  disclosure.append(summary, modelHeading, help, ChinaDailyTopics.mixture(catalog, article, topic, false), wordsHeading, ChinaDailyTopics.keywords(topic));
  modelDetails.replaceChildren(disclosure);
  modelDetails.hidden = false;
  // Keep the article and its public source link usable if the optional chart fails.
  void loadWordCalendar(catalog, article);
  void loadProtectedArticle(article);
}

async function loadProtectedArticle(article) {
  const readerAddress = safeURL(window.AUDIT_CONFIG.reader || '');
  if (!readerAddress) return;
  const container = $('protected-article');
  container.hidden = false;
  try {
    const {mountProtectedArticle} = await import('./protected-reader.js?v=2');
    mountProtectedArticle(container, readerAddress, article);
  } catch {
    container.textContent = 'The full-text reader could not load. Please reload this page to try again.';
  }
}

async function loadWordCalendar(catalog, article) {
  const container = $('article-word-calendar');
  container.hidden = false;
  container.textContent = 'Loading article word probabilities…';
  try {
    const {mountWordCalendar} = await import('../china-daily/word-calendar.js?v=1');
    await mountWordCalendar(container, catalog, article);
  } catch (error) {
    const message = document.createElement('p');
    message.className = 'word-calendar-error';
    message.textContent = 'The word calendar could not be loaded. You can still read the article and inspect its topics below.';
    const retry = document.createElement('button');
    retry.className = 'secondary';
    retry.textContent = 'Retry word calendar';
    retry.onclick = () => loadWordCalendar(catalog, article);
    container.replaceChildren(message, retry);
    console.error('Article word calendar:', error);
  }
}

async function loadDownloadedArticle() {
  if (!['KE', 'CI', 'RP'].includes(country) || !safeURL(url)) {
    throw Error('Choose an article from the audit results.');
  }
  const query = new URLSearchParams({country, url});
  const response = await fetch(window.AUDIT_CONFIG.api + '/downloaded-article?' + query);
  if (!response.ok) {
    let detail;
    try { detail = (await response.json()).detail; } catch {}
    throw Error(detail || 'The downloaded article could not be opened.');
  }
  const data = await response.json();
  $('outlet').textContent = data.outlet;
  $('quality').textContent = data.status === 'partial' ? 'Partial text' : 'Full text';
  $('collected').textContent = data.collected_at ? 'Collected ' + dateLabel(data.collected_at) : '';
  $('title').textContent = data.title || 'Article from ' + data.outlet;
  document.title = $('title').textContent + ' · China news audit';
  const original = safeURL(data.url);
  $('original').hidden = !original;
  if (original) $('original').href = original;
  $('partial-note').hidden = data.status !== 'partial';
  // Stored publisher content is always text; scripts and markup never execute.
  $('text').replaceChildren(...data.text.split(/\n\s*\n/).map(text => {
    const paragraph = document.createElement('p');
    paragraph.textContent = text;
    return paragraph;
  }));
}

async function load() {
  $('status').hidden = false;
  $('status').textContent = chinaDaily ? 'Loading article reference…' : 'Loading saved text…';
  $('retry').hidden = true;
  try {
    if (chinaDaily) await loadChinaDailyReference();
    else await loadDownloadedArticle();
    $('article').hidden = false;
    $('status').hidden = true;
  } catch (error) {
    $('status').textContent = error.message;
    $('retry').hidden = false;
  }
}

$('retry').onclick = load;
load();
