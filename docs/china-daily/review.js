const topicsElement = document.getElementById('topics');
const statusElement = document.getElementById('status');
const retry = document.getElementById('retry');
let catalog;

function renderTopics() {
  const sections = catalog.topics.map(topic => {
    const section = document.createElement('section');
    section.className = 'topic-section';
    const heading = document.createElement('h2');
    heading.textContent = topic.id + '. ' + topic.label;
    const articles = document.createElement('ul');
    articles.className = 'topic-articles';
    for (const article of topic.articles) {
      const item = document.createElement('li');
      const link = document.createElement('a');
      const target = new URL('../article/', location.href);
      target.searchParams.set('layer', 'china-daily');
      target.searchParams.set('id', article.id);
      link.href = target.href;
      link.textContent = article.title;
      item.append(link);
      articles.append(item);
    }
    section.append(heading, articles);
    return section;
  });
  topicsElement.replaceChildren(...sections);
  const count = catalog.topics.reduce((total, topic) => total + topic.articles.length, 0);
  document.getElementById('review-count').textContent = catalog.topics.length + ' topics · ' + count + ' articles';
}

async function load() {
  statusElement.hidden = false;
  statusElement.textContent = 'Loading topics…';
  retry.hidden = true;
  try {
    const response = await fetch('articles.json?v=5');
    if (!response.ok) throw Error('The China Daily topics could not be loaded.');
    catalog = await response.json();
    renderTopics();
    statusElement.hidden = true;
  } catch (error) {
    statusElement.textContent = error.message;
    retry.hidden = false;
  }
}

retry.onclick = load;
export function startReview() {
  if (!catalog) return load();
}
