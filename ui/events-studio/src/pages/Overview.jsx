import { useState } from 'react';
import { useCan, useWorkspace } from '../App';
import { Badge, CopyButton, useAsync } from '../components/ui';
import { Snippets } from '../components/snippets';
import { backend } from '../lib/backend';
import { brokerLabel, STATE_KINDS } from '../lib/brokers';
import { fmtInt } from '../lib/format';
import { NoExporterError, runQuery, scalarOf } from '../lib/analytics';
import { endpointsOf, snippetsOf } from '../lib/snippets';
import { Link, useRouter } from '../lib/router';

function Steps({ workspace, connections, channels, keys }) {
  const base = `/workspaces/${workspace.id}`;
  const steps = [
    { done: connections > 0, title: '1 · Connect a broker', text: 'Kafka, RabbitMQ, Pulsar, Redis, MQTT or Artemis: owned by the workspace, or one the gateway shares.', to: `${base}/brokers` },
    { done: channels > 0, title: '2 · Open a channel', text: 'A name your callers use, bound to a topic, a queue or a stream, with what they may do there.', to: `${base}/channels` },
    { done: keys > 0, title: '3 · Give a key', text: 'API keys, narrowed to some channels and operations, with quotas.', to: `${base}/keys` },
  ];
  return (
    <div className="grid cols-3 mb">
      {steps.map((s) => (
        <Link key={s.title} to={s.to} className="card clickable">
          <div className="row between">
            <h3>{s.title}</h3>
            {s.done && <Badge kind="positive">done</Badge>}
          </div>
          <p className="muted" style={{ marginTop: 6 }}>
            {s.text}
          </p>
        </Link>
      ))}
    </div>
  );
}

function DayNumbers({ workspace }) {
  const data = useAsync(async () => {
    try {
      const [published, consumed, failed] = await Promise.all(
        ['cloudapim_events_published_total', 'cloudapim_events_consumed_total', 'cloudapim_events_publish_failed_total'].map((q) => runQuery(workspace.id, q, { period: '24h' }))
      );
      return { published: scalarOf(published), consumed: scalarOf(consumed), failed: scalarOf(failed) };
    } catch (e) {
      if (e instanceof NoExporterError) return { noExporter: true };
      throw e;
    }
  }, [workspace.id]);
  const live = useAsync(() => backend.run('live.get', workspace.id), [workspace.id]);
  const d = data.data || {};
  const route = (live.data && live.data.route) || {};
  const numbers = d.noExporter || data.error
    ? [
        { label: 'Published (this node, since it started)', value: route.published },
        { label: 'Consumed (this node, since it started)', value: route.consumed },
        { label: 'Open subscriptions', value: route.subscriptions },
      ]
    : [
        { label: 'Published, last 24 hours', value: d.published },
        { label: 'Consumed, last 24 hours', value: d.consumed },
        { label: 'Refused, last 24 hours', value: d.failed },
      ];
  return (
    <div className="grid cols-3 mb">
      {numbers.map((n) => (
        <div key={n.label} className="card tight kpi">
          <div className="label">{n.label}</div>
          <div className="value">{fmtInt(n.value || 0)}</div>
        </div>
      ))}
    </div>
  );
}

export function OverviewPage() {
  const { workspace } = useWorkspace();
  const can = useCan();
  const { navigate } = useRouter();
  const [lang, setLang] = useState('curl');
  const [endpointId, setEndpointId] = useState('publish');
  const data = useAsync(async () => {
    const [connections, channels, keys] = await Promise.all([
      can('config:read') ? backend.run('connections.list', workspace.id) : [],
      can('config:read') ? backend.run('channels.list', workspace.id) : [],
      can('config:read') ? backend.run('keys.list', workspace.id) : [],
    ]);
    return { connections, channels, keys };
  }, [workspace.id]);
  const { connections = [], channels = [], keys = [] } = data.data || {};
  const channel = channels.find((c) => c.enabled) || channels[0];
  const endpoints = channel ? endpointsOf(channel) : [];
  const endpoint = endpoints.find((e) => e.id === endpointId) || endpoints[0];

  return (
    <div className="content">
      <div className="hero">
        <h1>{workspace.name}</h1>
        <p>
          {workspace.description || 'An event API'}:{' '}
          <span className="hero-url">
            <code>{workspace.base_url.replace(/^https?:\/\//, '')}</code>
            <CopyButton text={workspace.base_url} title="Copy the base URL" />
          </span>
        </p>
        <div className="row" style={{ justifyContent: 'center', marginTop: 14 }}>
          <button className="btn primary" hidden={!can('console:read')} onClick={() => navigate(`/workspaces/${workspace.id}/console`)}>
            Open the console
          </button>
          <button className="btn" onClick={() => navigate(`/workspaces/${workspace.id}/api`)}>
            See the API
          </button>
          <button className="btn" hidden={!can('keys:manage')} onClick={() => navigate(`/workspaces/${workspace.id}/keys`)}>
            Get an API key
          </button>
        </div>
      </div>

      {!workspace.enabled && <div className="alert warning mb">This workspace is disabled: its route answers nothing.</div>}

      <Steps workspace={workspace} connections={connections.length} channels={channels.length} keys={keys.length} />

      {can('activity:read') && <DayNumbers workspace={workspace} />}

      {endpoint && (
        <div className="card mb">
          <div className="card-title">
            <h2>Quickstart · {channel.name}</h2>
            <div className="row">
              <select className="sm" value={endpoint.id} onChange={(e) => setEndpointId(e.target.value)}>
                {endpoints.map((e) => (
                  <option key={e.id} value={e.id}>
                    {e.title}
                  </option>
                ))}
              </select>
              <CopyButton text={workspace.base_url} className="btn sm" label="Copy URL" />
            </div>
          </div>
          <Snippets snippets={snippetsOf(endpoint, workspace, channel)} lang={lang} onLang={setLang} />
          <p className="muted small" style={{ marginTop: 10 }}>
            <span className="mono">
              {endpoint.method} {endpoint.path(channel.name)}
            </span>{' '}
            · {endpoint.summary}
          </p>
        </div>
      )}

      <div className="grid cols-2">
        <div className="card">
          <div className="card-title">
            <h2>Brokers</h2>
            <Link className="link small" to={`/workspaces/${workspace.id}/brokers`}>
              Manage
            </Link>
          </div>
          {connections.length === 0 && <p className="muted">No broker yet.</p>}
          {connections.map((c) => (
            <div key={c.id} className="row between" style={{ padding: '6px 0' }}>
              <span className="truncate">
                {c.name} <span className="faint small">{brokerLabel(c.broker)}</span>
              </span>
              <Badge kind={STATE_KINDS[(c.status && c.status.state) || 'unknown']}>{(c.status && c.status.state) || 'unknown'}</Badge>
            </div>
          ))}
        </div>
        <div className="card">
          <div className="card-title">
            <h2>Channels</h2>
            <Link className="link small" to={`/workspaces/${workspace.id}/channels`}>
              Manage
            </Link>
          </div>
          {channels.length === 0 && <p className="muted">No channel yet.</p>}
          {channels.map((c) => (
            <div key={c.name} className="row between" style={{ padding: '6px 0' }}>
              <span className="mono truncate">{c.name}</span>
              <span className="row" style={{ gap: 4 }}>
                {!c.enabled && <Badge>disabled</Badge>}
                {c.operations.map((o) => (
                  <Badge key={o} kind="accent">
                    {o}
                  </Badge>
                ))}
              </span>
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}
