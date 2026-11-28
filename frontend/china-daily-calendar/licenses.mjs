import {readFile, readdir, writeFile} from 'node:fs/promises';

const lock = JSON.parse(await readFile(new URL('./package-lock.json', import.meta.url), 'utf8'));
const notices = ['Third-party licenses for the bundled article word calendar.'];
for (const [path, info] of Object.entries(lock.packages)) {
  if (!path || info.dev) continue;
  const directory = new URL(`./${path}/`, import.meta.url);
  const licenses = (await readdir(directory)).filter(name => /^(license|licence|copying)(\.|$)/i.test(name));
  if (!licenses.length) throw Error(`Missing license for ${path}`);
  notices.push(`\n${path.replace(/^node_modules\//, '')} ${info.version}\n${'='.repeat(72)}`);
  for (const name of licenses) notices.push(await readFile(new URL(name, directory), 'utf8'));
}
await writeFile(new URL('../../docs/china-daily/word-calendar-licenses.txt', import.meta.url), notices.join('\n').trimEnd() + '\n');
