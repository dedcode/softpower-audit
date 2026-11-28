# China Daily article word calendars

The shared `/article/?layer=china-daily&id=...` page mounts the actual
`react-activity-calendar` component for each of the 50 review articles. Dependencies
are pinned and bundled locally, so GitHub Pages does not depend on an external CDN.

Build from this directory with `npm ci` then `npm run build`. Commit the source,
lockfile, generated JS/CSS, and license notices under `docs/china-daily/`.

To regenerate public numerical data, run from the repository root:

```sh
python3 scripts/build_china_daily_word_calendars.py /path/to/article_model_word_distributions.json
```

The script joins review articles to original STM records by `model_doc_id`, validates
all 7,000 displayed probabilities against the complete 25-topic mixtures and the
exported topic-word probabilities, and checks normalization and coverage. The
manifest records the original export's SHA-256. Public outputs contain numerical
model results only, without article text or signed export URLs.

Every cell represents one of the article's 140 highest-probability model words,
sorted alphabetically down columns. Internal synthetic dates position cells in
seven-row columns; no dates are exposed in labels. Intensity uses four equal-width
bands between that article's minimum and maximum displayed probability. Hover,
tap, the accessible word table, and the JSON download give the actual values.
Probabilities remain normalized over the original 30,000-word vocabulary, never
over the displayed subset. Topic labels are the existing provisional labels.
