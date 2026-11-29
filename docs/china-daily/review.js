'use strict';

const topicsElement = document.getElementById('topics');
const filter = document.getElementById('topic-filter');
const statusElement = document.getElementById('status');
const retry = document.getElementById('retry');
let catalog;

function renderTopics() {
  const topics = catalog.topics.filter(topic => !filter.value || String(topic.id) === filter.value);
  const sections = topics.map(topic => {
    const section = document.createElement('section');
    section.className = 'topic-section';
    const heading = document.createElement('h2');
    heading.textContent = topic.id + '. ' + topic.label;
    const articles = document.createElement('div');
    articles.className = 'topic-articles';
    for (const article of topic.articles) {
      const card = document.createElement('article');
      const title = document.createElement('h3');
      const link = document.createElement('a');
      const target = new URL('../article/', location.href);
      target.searchParams.set('layer', 'china-daily');
      target.searchParams.set('id', article.id);
      target.searchParams.set('back', location.search);
      link.href = target.href;
      link.textContent = article.title;
      title.append(link);
      const date = document.createElement('time');
      date.dateTime = article.date;
      date.textContent = new Date(article.date + 'T00:00:00Z').toLocaleDateString('en-GB', {
        day: 'numeric', month: 'short', year: 'numeric', timeZone: 'UTC'
      });
      const source = document.createElement('a');
      source.className = 'source-link';
      source.href = article.url;
      source.target = '_blank';
      source.rel = 'noopener noreferrer';
      source.textContent = 'Read on China Daily ↗';
      card.append(date, title, source);
      if (article.selection_method === 'topic_fit') {
        const selection = document.createElement('p');
        selection.className = 'selection-note';
        selection.textContent = article.topic_weights ? 'Selected for topic fit · matched to a modeled article' : 'Selected for topic fit';
        card.append(selection);
      }
      card.append(ChinaDailyTopics.mixture(catalog, article, topic));
      articles.append(card);
    }
    section.append(heading, ChinaDailyTopics.keywords(topic), articles);
    return section;
  });
  topicsElement.replaceChildren(...sections);
  const articleCount = topics.reduce((total, topic) => total + topic.articles.length, 0);
  document.getElementById('review-count').textContent = topics.length + (topics.length === 1 ? ' topic' : ' topics') + ' · ' + articleCount + ' articles';
}

function applyURL() {
  const topic = new URLSearchParams(location.search).get('topic');
  filter.value = catalog.topics.some(item => String(item.id) === topic) ? topic : '';
  renderTopics();
}

async function load() {
  statusElement.hidden = false;
  statusElement.textContent = 'Loading topics…';
  retry.hidden = true;
  try {
    const response = await fetch('articles.json?v=5');
    if (!response.ok) throw Error('The China Daily topics could not be loaded.');
    catalog = await response.json();
    filter.replaceChildren(new Option('All topics', ''), ...catalog.topics.map(topic => new Option(topic.id + '. ' + topic.label, topic.id)));
    filter.disabled = false;
    applyURL();
    statusElement.hidden = true;
  } catch (error) {
    statusElement.textContent = error.message;
    retry.hidden = false;
  }
}

filter.onchange = () => {
  const url = new URL(location.href);
  if (filter.value) url.searchParams.set('topic', filter.value);
  else url.searchParams.delete('topic');
  history.pushState(null, '', url);
  renderTopics();
};
window.addEventListener('popstate', () => { if (catalog) applyURL(); });
retry.onclick = load;
export function startReview() {
  if (catalog) applyURL();
  else return load();
}
