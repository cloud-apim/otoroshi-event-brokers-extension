import { useState } from 'react';
import { useWorkspace } from '../App';
import { Badge, ErrorAlert, Loading, PageHeader, Select, Tabs, useAsync } from '../components/ui';
import { backend } from '../lib/backend';
import { STATE_KINDS } from '../lib/brokers';
import { itemsOf, NoExporterError, PERIODS, runQuery } from '../lib/analytics';
import { fmtDate } from '../lib/format';
import { useQueryState } from '../lib/router';

function Calls({ items }) {
  return (
    <div className="card flush">
      <div className="table-wrap">
        <table className="table">
          <thead>
            <tr>
              <th>When</th>
              <th>Call</th>
              <th>Channel</th>
              <th>Status</th>
              <th>Duration</th>
              <th>Api key</th>
              <th>From</th>
            </tr>
          </thead>
          <tbody>
            {items.length === 0 && (
              <tr>
                <td colSpan={7} className="faint">
                  No call over this period.
                </td>
              </tr>
            )}
            {items.map((c) => (
              <tr key={c.key}>
                <td className="small nowrap">{fmtDate(c.ts)}</td>
                <td className="mono small truncate" style={{ maxWidth: 360 }} title={c.url}>
                  {c.method} {String(c.url).replace(/^https?:\/\/[^/]+/, '')}
                </td>
                <td className="mono">{c.channel}</td>
                <td>
                  <Badge kind={Number(c.status) >= 400 ? 'negative' : 'positive'}>{c.status}</Badge>
                </td>
                <td className="small">{c.duration_ms} ms</td>
                <td className="mono small">{c.apikey}</td>
                <td className="mono small">{c.from}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}

function States({ items }) {
  return (
    <div className="card flush">
      <div className="table-wrap">
        <table className="table">
          <thead>
            <tr>
              <th>When</th>
              <th>Broker</th>
              <th>State</th>
              <th>Was</th>
              <th>Node</th>
              <th>Error</th>
            </tr>
          </thead>
          <tbody>
            {items.length === 0 && (
              <tr>
                <td colSpan={6} className="faint">
                  No change of state over this period.
                </td>
              </tr>
            )}
            {items.map((c) => (
              <tr key={c.key}>
                <td className="small nowrap">{fmtDate(c.ts)}</td>
                <td>{c.connection}</td>
                <td>
                  <Badge kind={STATE_KINDS[c.state] || ''}>{c.state}</Badge>
                </td>
                <td className="small">{c.previous}</td>
                <td className="small mono">{c.node}</td>
                <td className="small">{c.error === '—' ? '' : c.error}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}

export function LogsPage() {
  const { workspace } = useWorkspace();
  const [query, setQuery] = useQueryState();
  const [tab, setTab] = useState('calls');
  const period = PERIODS.some((p) => p.value === query.period) ? query.period : '24h';
  const channel = query.channel || '';
  const channels = useAsync(() => backend.run('channels.list', workspace.id), [workspace.id]);
  const data = useAsync(async () => {
    try {
      const params = { top_n: 200, ...(channel ? { channel } : {}) };
      const [calls, errors, states] = await Promise.all([
        runQuery(workspace.id, 'cloudapim_events_recent_calls', { period, params }),
        runQuery(workspace.id, 'cloudapim_events_recent_calls', { period, params, err: true }),
        runQuery(workspace.id, 'cloudapim_events_connection_changes', { period, params: { top_n: 200 } }),
      ]);
      return { calls: itemsOf(calls), errors: itemsOf(errors), states: itemsOf(states) };
    } catch (e) {
      if (e instanceof NoExporterError || (e && e.status === 503)) return { noExporter: true };
      throw e;
    }
  }, [workspace.id, period, channel]);
  const d = data.data || {};
  return (
    <div className="content">
      <PageHeader title="Logs" description="The latest calls of the channels, the ones answered with an error, and the changes of state of the brokers.">
        <div className="row">
          <Select value={channel} onChange={(v) => setQuery({ channel: v })} placeholder="Every channel" options={(channels.data || []).map((c) => ({ value: c.name, label: c.name }))} />
          <Select value={period} onChange={(v) => setQuery({ period: v })} options={PERIODS.map((p) => ({ value: p.value, label: p.label }))} />
          <button className="btn sm" onClick={data.reload}>
            Refresh
          </button>
        </div>
      </PageHeader>
      <ErrorAlert error={data.error} />
      {data.loading && !data.data && <Loading />}
      {d.noExporter && <div className="alert info">The logs need the user analytics of Otoroshi (an analytics exporter to PostgreSQL).</div>}
      {d.calls && (
        <>
          <Tabs
            value={tab}
            onChange={setTab}
            tabs={[
              { value: 'calls', label: `Calls (${d.calls.length})` },
              { value: 'errors', label: `Errors (${d.errors.length})` },
              { value: 'states', label: `Brokers (${d.states.length})` },
            ]}
          />
          <div style={{ marginTop: 14 }}>
            {tab === 'calls' && <Calls items={d.calls} />}
            {tab === 'errors' && <Calls items={d.errors} />}
            {tab === 'states' && <States items={d.states} />}
          </div>
        </>
      )}
    </div>
  );
}
