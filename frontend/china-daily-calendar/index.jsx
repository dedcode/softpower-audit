import React, {useState} from 'react';
import {createRoot} from 'react-dom/client';
import {ActivityCalendar} from 'react-activity-calendar';
import 'react-activity-calendar/tooltips.css';
import './style.css';

const roots = new WeakMap();
const percent = (value, digits = 4) => (value * 100).toLocaleString('en-US', {
  maximumFractionDigits: digits,
}) + '%';

function WordCalendar({sample, catalog, dataURL}) {
  const [selected, setSelected] = useState(null);
  const topics = new Map(catalog.topics.map(topic => [topic.id, topic.label]));
  const words = [...sample.words].sort((a, b) => a.word.localeCompare(b.word, 'en'));
  const minimum = Math.min(...words.map(word => word.probability));
  const maximum = Math.max(...words.map(word => word.probability));
  const byDate = new Map();
  const data = words.map((word, index) => {
    // These coordinates only give the library 20 complete seven-cell columns.
    // Dates are removed from rendered labels: the cells represent words, not time.
    const date = new Date(Date.UTC(2023, 0, 1 + index)).toISOString().slice(0, 10);
    byDate.set(date, word);
    return {
      date, count: word.probability,
      level: maximum === minimum ? 4 : 1 + Math.min(3, Math.floor(4 * (word.probability - minimum) / (maximum - minimum))),
    };
  });
  function contribution(word) {
    const values = word.topic_probabilities.map((beta, k) => beta * sample.theta[k]);
    const k = values.indexOf(Math.max(...values));
    return {topic: topics.get(k + 1), theta: sample.theta[k], beta: word.topic_probabilities[k]};
  }
  function describe(word) {
    const top = contribution(word);
    return `${word.word} · P(word | article): ${percent(word.probability, 6)}. Largest topic contribution: ${top.topic}; topic weight: ${percent(top.theta)}; P(word | topic): ${percent(top.beta, 6)}.`;
  }
  return <>
    <h2 id="word-calendar-heading">Article word probabilities</h2>
    <p className="word-calendar-intro">Each square is a word. Darker green means a higher probability in this article’s topic mixture. Hover or tap to inspect.</p>
    <div className="word-calendar-panel">
      <ActivityCalendar
        data={data}
        theme={{light: ['#aceebb', '#4ac26b', '#2da44e', '#116329']}}
        colorScheme="light" blockSize={10} blockMargin={3} blockRadius={2}
        fontSize={11} minLevel={1} maxLevel={4} weekStart={0}
        showMonthLabels={false} showWeekdayLabels={false} showTotalCount={false}
        showColorLegend={true}
        labels={{legend: {less: percent(minimum, 3), more: percent(maximum, 3)}}}
        renderBlock={(block, activity) => {
          const word = byDate.get(activity.date);
          return React.cloneElement(block, {
            'data-date': undefined, 'data-word': word.word,
            'aria-label': describe(word), onClick: () => setSelected(word),
          });
        }}
        tooltips={{activity: {text: activity => describe(byDate.get(activity.date)), placement: 'top', hoverRestMs: 40}}}
      />
      <p className="word-calendar-layout-note">140 highest-probability words · arranged alphabetically</p>
    </div>
    <p className="word-calendar-selection" aria-live="polite" aria-atomic="true">
      {selected ? describe(selected) : 'Tap a square to keep its word and probability here.'}
    </p>
    <p className="word-calendar-coverage">These words account for <strong>{percent(sample.displayed_probability_mass, 2)}</strong> of the model’s word probability for this article. The remaining {sample.vocabulary_size - sample.words.length > 0 ? (sample.vocabulary_size - sample.words.length).toLocaleString('en-US') : 0} words account for {percent(sample.other_words_mass, 2)}.</p>
    <details className="word-calendar-method">
      <summary>How these probabilities are calculated</summary>
      <p>From the original 25-topic STM: each topic’s word probability (β) is multiplied by that topic’s weight in this article (θ), then summed across all 25 topics.</p>
      <code>P(word | article) = Σ θ(article, topic) × β(topic, word)</code>
      <p>The calculation uses the full 30,000-word model vocabulary. The displayed 140 words retain their original probabilities. Colors use four equal-width probability bands within this article, so compare the numbers when comparing articles. Words may appear here even if they do not occur in the article’s text.</p>
      <a href={dataURL.href} download={`${sample.article_id}-word-probabilities.json`}>Download this article’s model probabilities (JSON)</a>
    </details>
    <details className="word-calendar-values">
      <summary>Browse all 140 words and probabilities</summary>
      <div className="word-calendar-table-scroll" tabIndex="0" role="region" aria-label="Article word probabilities">
        <table>
          <thead><tr><th scope="col">Word</th><th scope="col">P(word | article)</th><th scope="col">Largest topic contribution</th></tr></thead>
          <tbody>{sample.words.map(word => <tr key={word.word}>
            <th scope="row">{word.word}</th><td>{percent(word.probability, 6)}</td><td>{contribution(word).topic}</td>
          </tr>)}</tbody>
        </table>
      </div>
    </details>
  </>;
}

export async function mountWordCalendar(container, catalog, article) {
  const dataURL = new URL(`./word-probabilities/${encodeURIComponent(article.id)}.json`, import.meta.url);
  const response = await fetch(dataURL);
  if (!response.ok) throw Error('The model probabilities could not be loaded.');
  const sample = await response.json();
  if (sample.article_id !== article.id || sample.model_doc_id !== article.model_doc_id
      || sample.theta.length !== 25 || sample.words.length !== 140
      || sample.words.some(word => !Number.isFinite(word.probability) || word.topic_probabilities.length !== 25)) {
    throw Error('The model probabilities do not match this article.');
  }
  let root = roots.get(container);
  if (!root) {
    container.replaceChildren();
    root = createRoot(container);
    roots.set(container, root);
  }
  root.render(<WordCalendar key={article.id} sample={sample} catalog={catalog} dataURL={dataURL} />);
}
