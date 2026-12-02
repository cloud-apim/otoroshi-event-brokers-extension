import { useState } from 'react';
import { useWorkspace } from '../App';
import { Badge, CopyButton, Empty, ErrorAlert, Loading, PageHeader, useAsync } from '../components/ui';
import { Snippets } from '../components/snippets';
import { Icon } from '../components/icons';
import { backend } from '../lib/backend';
import { endpointsOf, snippetsOf } from '../lib/snippets';

function download(name, json) {
  const blob = new Blob([JSON.stringify(json, null, 2)], { type: 'application/json' });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = name;
  a.click();
  URL.revokeObjectURL(url);
}

function Endpoint({ workspace, channel, endpoint }) {
  const [lang, setLang] = useState('curl');
  return (
    <div className="card mb">
      <div className="card-title">
        <h3>
          <span className="mono">
            {endpoint.method} {endpoint.path(channel.name)}
          </span>
        </h3>
        <span className="muted small">{endpoint.title}</span>
      </div>
      <p className="muted small mb">{endpoint.summary}</p>
      <Snippets snippets={snippetsOf(endpoint, workspace, channel)} lang={lang} onLang={setLang} />
    </div>
  );
}

export function ApiPage() {
  const { workspace } = useWorkspace();
  const channels = useAsync(() => backend.run('channels.list', workspace.id), [workspace.id]);
  const asyncapi = useAsync(() => backend.run('asyncapi.get', workspace.id), [workspace.id]);
  const list = (channels.data || []).filter((c) => c.enabled);
  return (
    <div className="content">
      <PageHeader title="API" description="What the event API serves, channel by channel, and how to call it.">
        {asyncapi.data && (
          <button className="btn" onClick={() => download(`${workspace.slug || workspace.id}-asyncapi.json`, asyncapi.data)}>
            <Icon name="download" />
            AsyncAPI document
          </button>
        )}
      </PageHeader>
      <div className="card mb">
        <div className="row between">
          <div>
            <div className="muted small">Base URL</div>
            <div className="mono">{workspace.base_url}</div>
          </div>
          <CopyButton text={workspace.base_url} className="btn sm" label="Copy" />
        </div>
        <p className="muted small" style={{ marginTop: 10 }}>
          {workspace.settings.keys_required
            ? 'Every call names an API key: basic authorization with its client id and secret, or the Otoroshi-Client-Id and Otoroshi-Client-Secret headers.'
            : 'This workspace does not require a key.'}{' '}
          <span className="mono">GET {workspace.base_url}/channels</span> lists the channels a caller may use, <span className="mono">GET {workspace.base_url}/asyncapi.json</span> describes
          them. Options a channel lets its callers set go in <span className="mono">x-ca-event-broker-opts-*</span> query params or headers.
        </p>
      </div>
      <ErrorAlert error={channels.error} />
      {channels.loading && !channels.data && <Loading />}
      {channels.data && list.length === 0 && (
        <div className="card">
          <Empty title="No channel yet">The API serves the channels of the workspace.</Empty>
        </div>
      )}
      {list.map((c) => (
        <div key={c.name} style={{ marginBottom: 24 }}>
          <div className="page-header" style={{ marginBottom: 10 }}>
            <div>
              <h2 className="mono">{c.name}</h2>
              <p>{c.description}</p>
            </div>
            <div className="row" style={{ gap: 4 }}>
              {c.operations.map((o) => (
                <Badge key={o} kind="accent">
                  {o}
                </Badge>
              ))}
            </div>
          </div>
          {endpointsOf(c).map((e) => (
            <Endpoint key={e.id} workspace={workspace} channel={c} endpoint={e} />
          ))}
        </div>
      ))}
    </div>
  );
}
