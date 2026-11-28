'use strict';

window.ChinaDailyTopics = (() => {
  function element(tag, className, text) {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (text !== undefined) node.textContent = text;
    return node;
  }

  function percent(weight, digits = 2) {
    const value = 100 * weight;
    return value > 0 && value < 10 ** -digits ? '<' + (10 ** -digits).toFixed(digits) + '%' : value.toFixed(digits) + '%';
  }

  function ranked(catalog, article) {
    if (!Array.isArray(article.topic_weights) || article.topic_weights.length !== 25) return [];
    return catalog.topics.map(topic => ({topic, weight: article.topic_weights[topic.id - 1]}))
      .sort((a, b) => b.weight - a.weight || a.topic.id - b.topic.id);
  }

  function wordDistribution(topic, vocabularySize) {
    const distribution = topic.word_distribution;
    const panel = element('div', 'word-probabilities');
    if (!distribution) return panel;
    const caption = 'Topic ' + topic.id + ': probability of each word within this topic';
    const scroll = element('div', 'word-table-scroll');
    scroll.tabIndex = 0;
    scroll.setAttribute('role', 'region');
    scroll.setAttribute('aria-label', caption + '; scroll to see all 20 words');
    const table = element('table', 'word-probability-table');
    table.append(element('caption', '', caption));
    const head = element('thead');
    const header = element('tr');
    for (const label of ['Word', 'Probability']) {
      const cell = element('th', '', label);
      cell.scope = 'col';
      header.append(cell);
    }
    head.append(header);
    const body = element('tbody');
    for (const {word, probability} of distribution.top_words) {
      const row = element('tr');
      const label = element('th', '', word);
      label.scope = 'row';
      row.append(label, element('td', '', percent(probability, 4)));
      body.append(row);
    }
    table.append(head, body);
    scroll.append(table);
    panel.append(scroll);
    panel.append(element('p', 'word-mass', 'Top 20 words: ' + percent(distribution.top_words_mass) + ' · Remaining ' + (vocabularySize - 20).toLocaleString('en-US') + ' words: ' + percent(distribution.other_words_mass)));
    panel.append(element('p', 'topic-help', 'Original probabilities over all ' + vocabularySize.toLocaleString('en-US') + ' model words; the displayed words have not been rescaled to total 100%.'));
    panel.append(element('p', 'keyword-preview', 'Distinctive words (FREX) · ' + topic.keywords.frex.join(', ')));
    return panel;
  }

  function articleWords(catalog, article, rows) {
    const panel = element('section', 'article-topic-words');
    panel.setAttribute('aria-label', 'Topic-defining word distributions');
    const label = element('label', 'word-topic-select');
    label.append(element('span', '', 'Topic-defining word distribution'));
    const select = element('select');
    select.setAttribute('aria-label', 'Word distribution for ' + article.title);
    for (const {topic, weight} of rows) {
      select.append(new Option(topic.id + '. ' + topic.label + ' (' + percent(weight) + ' of article)', topic.id));
    }
    label.append(select);
    const explanation = element('p', 'topic-help', 'A topic is a distribution over words. Select any topic to inspect its defining words and probabilities. This distribution is shared across articles; it is not this article’s word counts.');
    const display = element('div');
    const update = () => {
      const topic = catalog.topics.find(t => t.id === Number(select.value));
      display.replaceChildren(wordDistribution(topic, catalog.model.vocabulary_size));
    };
    select.onchange = update;
    update();
    panel.append(label, explanation, display);
    return panel;
  }

  function keywords(topic) {
    const wrapper = element('div', 'topic-keywords');
    if (!topic.keywords) return wrapper;
    wrapper.append(element('p', 'keyword-preview', 'Distinctive words · ' + topic.keywords.frex.slice(0, 5).join(', ')));
    const details = element('details', 'keyword-details');
    details.append(element('summary', '', 'All keywords & topic diagnostics'));
    for (const [key, label] of [['probability', 'Highest-probability words'], ['frex', 'Distinctive words (FREX)']]) {
      const paragraph = element('p');
      paragraph.append(element('strong', '', label + ': '), document.createTextNode(topic.keywords[key].join(', ')));
      details.append(paragraph);
    }
    details.append(element('p', 'topic-help', 'These words define the topic across the model. FREX balances how frequent and distinctive a word is; these are not keywords extracted from this particular article.'));
    if (topic.diagnostics) {
      details.append(element('p', 'topic-diagnostics', 'Semantic coherence: ' + topic.diagnostics.semantic_coherence.toFixed(2) + ' · Exclusivity: ' + topic.diagnostics.exclusivity.toFixed(2)));
      details.append(element('p', 'topic-help', 'Coherence measures how often top words occur together; exclusivity measures how specific they are to this topic. Compare within this fitted model; neither is a label-accuracy score.'));
    }
    wrapper.append(details);
    return wrapper;
  }

  function mixture(catalog, article, reviewTopic, expanded = false) {
    const panel = element('div', 'topic-mixture');
    const rows = ranked(catalog, article);
    if (!rows.length) {
      panel.append(element('p', 'topic-help', 'Topic weights have not yet been loaded for this article.'));
      return panel;
    }
    panel.append(element('p', 'review-weight', 'Article’s topic ' + reviewTopic.id + ' weight · ' + percent(article.topic_weights[reviewTopic.id - 1])));
    if (rows[0].topic.id !== reviewTopic.id) {
      panel.append(element('p', 'topic-help', 'The model’s largest weight is topic ' + rows[0].topic.id + ', ' + rows[0].topic.label + '.'));
    }
    const top = element('ol', 'mixture-top');
    top.setAttribute('aria-label', 'Top three topics');
    for (const {topic, weight} of rows.slice(0, 3)) {
      const row = element('li');
      const label = element('div', 'mixture-label');
      label.append(element('span', '', topic.id + '. ' + topic.label), element('strong', '', percent(weight)));
      const track = element('div', 'mixture-track');
      track.setAttribute('aria-hidden', 'true');
      const bar = element('span');
      bar.style.width = (weight * 100) + '%';
      track.append(bar);
      row.append(label, track);
      top.append(row);
    }
    if (rows.every(row => row.topic.word_distribution) && catalog.model.vocabulary_size) {
      panel.append(articleWords(catalog, article, rows));
    }
    panel.append(element('p', 'review-weight', 'Article topic mixture · top three'), top);
    const details = element('details', 'all-topic-weights');
    details.open = expanded;
    details.append(element('summary', '', 'All 25 topic weights'));
    const table = element('table', 'mixture-table');
    table.append(element('caption', '', 'Topic mixture, largest first. Percentages are rounded; the underlying 25 weights sum to approximately 100%.'));
    const head = element('thead');
    const header = element('tr');
    for (const label of ['Topic', 'Weight']) {
      const th = element('th', '', label);
      th.scope = 'col';
      header.append(th);
    }
    head.append(header);
    const body = element('tbody');
    for (const {topic, weight} of rows) {
      const row = element('tr', topic.id === reviewTopic.id ? 'review-topic-row' : '');
      const label = element('th', '', topic.id + '. ' + topic.label);
      label.scope = 'row';
      row.append(label, element('td', '', percent(weight, 4)));
      body.append(row);
    }
    table.append(head, body);
    details.append(table, element('p', 'topic-help', 'Model record: ' + article.model_doc_id + '. ' + (article.model_match_method === 'unique_normalized_title_and_date' ? 'Public replacement matched by normalized title and publication date.' : 'Matched by the original document ID.')));
    panel.append(details);
    return panel;
  }
  return {ranked, percent, keywords, mixture, wordDistribution};
})();
