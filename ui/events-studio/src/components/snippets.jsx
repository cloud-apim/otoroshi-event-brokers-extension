import { CopyButton, Tabs } from './ui';
import { LANGUAGES } from '../lib/snippets';

/** the snippets of an endpoint, one tab per language. `lang` falls back to curl */
export function Snippets({ snippets, lang, onLang, copy = true }) {
  const current = snippets[lang] ? lang : 'curl';
  const languages = Object.keys(snippets);
  return (
    <div className="snippet">
      {languages.length > 1 && <Tabs value={current} onChange={onLang} tabs={languages.map((l) => ({ value: l, label: LANGUAGES[l] || l }))} />}
      <div className="snippet-code">
        {copy && <CopyButton text={snippets[current]} title="Copy the code" />}
        <pre>
          <code>{snippets[current]}</code>
        </pre>
      </div>
    </div>
  );
}
