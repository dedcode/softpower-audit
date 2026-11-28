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
    panel.append(element('p', 'review-weight', 'Topic ' + reviewTopic.id + ' weight · ' + percent(article.topic_weights[reviewTopic.id - 1])));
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
    panel.append(top);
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
  return {ranked, percent, keywords, mixture};
})();
