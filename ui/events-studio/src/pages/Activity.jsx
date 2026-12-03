import { useState } from 'react';
import { useWorkspace } from '../App';
import { AreaChart } from '../components/charts';
import { ErrorAlert, Loading, PageHeader, Select, useAsync } from '../components/ui';
import { backend } from '../lib/backend';
import { itemsOf, NoExporterError, PERIODS, runQuery, scalarOf, seriesOf } from '../lib/analytics';
import { fmtInt, fmtMs, fmtNumber } from '../lib/format';
import { useQueryState } from '../lib/router';

const KPIS = [
  { id: 'cloudapim_events_published_total', label: 'Published', format: fmtInt },
  { id: 'cloudapim_events_consumed_total', label: 'Consumed', format: fmtInt },
  { id: 'cloudapim_events_publish_failed_total', label: 'Refused', format: fmtInt, inverse: true },
  { id: 'cloudapim_events_publish_failure_rate', label: 'Failure rate', format: (v) => `${(Number(v) || 0).toFixed(2)}%`, inverse: true },
  { id: 'cloudapim_events_publish_latency_avg', label: 'Publish latency', format: fmtMs, inverse: true },
  { id: 'cloudapim_events_connection_outages_total', label: 'Broker outages', format: fmtInt, inverse: true },
];

// the view of one consumer: what its calls did, the brokers being everybody's
const KEY_KPIS = [
  { id: 'requests_total', label: 'Calls', format: fmtInt },
  { id: 'errors_total', label: 'Calls in error', format: fmtInt, inverse: true },
  ...KPIS.slice(0, 4),
];

const CHARTS = [
  { id: 'cloudapim_events_traffic_over_time', title: 'Events over time', stacked: false, format: fmtNumber },
  { id: 'cloudapim_events_by_channel_over_time', title: 'Busiest channels', stacked: true, format: fmtNumber },
  { id: 'cloudapim_events_subscribers_over_time', title: 'Open subscriptions', stacked: false, format: fmtInt },
  { id: 'cloudapim_events_publish_latency_over_time', title: 'Publish latency', stacked: false, format: fmtMs },
];

function Delta({ value, previous, inverse }) {
  if (previous === null || previous === undefined) return null;
  if (previous === 0) return value > 0 ? <span className="delta up">new</span> : <span className="faint small">—</span>;
  const ratio = (value - previous) / previous;
  const good = inverse ? ratio < 0 : ratio >= 0;
  return (
    <span className={`delta ${good ? 'up' : 'down'}`}>
      {ratio >= 0 ? '↑' : '↓'} {Math.abs(ratio * 100).toFixed(1)}%
    </span>
  );
}

function Ranking({ title, items, format = fmtInt, onPick }) {
  const max = Math.max(1, ...items.map((i) => Number(i.value) || 0));
  return (
    <div className="card">
      <h2>{title}</h2>
      {items.length === 0 && <p className="faint small" style={{ marginTop: 8 }}>Nothing over this period.</p>}
      <div style={{ marginTop: 10 }}>
        {items.map((i) => (
          <div key={i.key} style={{ marginBottom: 8, cursor: onPick ? 'pointer' : 'default' }} onClick={onPick ? () => onPick(i.key) : undefined} title={onPick ? 'Narrow the activity to it' : undefined}>
            <div className="row between small">
              <span className="mono truncate">{i.label || i.key}</span>
              <span>{format(i.value)}</span>
            </div>
            <div className="bar-track" style={{ marginTop: 3 }}>
              <span style={{ width: `${(100 * (Number(i.value) || 0)) / max}%` }} />
            </div>
          </div>
        ))}
      </div>
    </div>
  );
}

function Live({ workspace }) {
  const live = useAsync(() => backend.run('live.get', workspace.id), [workspace.id]);
  const data = live.data || {};
  const route = data.route || {};
  const channels = Object.entries(data.channels || {});
  return (
    <>
      <div className="grid cols-4 mb">
        {[
          ['Published', route.published],
          ['Refused', route.publish_failed],
          ['Consumed', route.consumed],
          ['Open subscriptions', route.subscriptions],
        ].map(([label, value]) => (
          <div key={label} className="card tight kpi">
            <div className="label">{label}</div>
            <div className="value">{fmtInt(value || 0)}</div>
          </div>
        ))}
      </div>
      <div className="card flush">
        <div className="table-wrap">
          <table className="table">
            <thead>
              <tr>
                <th>Channel</th>
                <th>Published</th>
                <th>Refused</th>
                <th>Consumed</th>
                <th>Acked</th>
                <th>Open</th>
                <th>Publish latency</th>
              </tr>
            </thead>
            <tbody>
              {channels.length === 0 && (
                <tr>
                  <td colSpan={7} className="faint">
                    Nothing went through this node yet.
                  </td>
                </tr>
              )}
              {channels.map(([name, c]) => (
                <tr key={name}>
                  <td className="mono">{name}</td>
                  <td>{fmtInt(c.published)}</td>
                  <td>{fmtInt(c.publish_failed)}</td>
                  <td>{fmtInt(c.consumed)}</td>
                  <td>{fmtInt(c.acked)}</td>
                  <td>{fmtInt(c.subscriptions)}</td>
                  <td>{fmtMs(c.publish_ms && c.publish_ms.mean)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>
    </>
  );
}

export function ActivityPage() {
  const { workspace } = useWorkspace();
  const [query, setQuery] = useQueryState();
  const period = PERIODS.some((p) => p.value === query.period) ? query.period : '24h';
  const channel = query.channel || '';
  // one consumer: the api key the page is narrowed to (the usage button of the API Keys page)
  const apikey = query.apikey || '';
  const keys = useAsync(() => backend.run('keys.list', workspace.id).catch(() => []), [workspace.id]);
  const kpis = apikey ? KEY_KPIS : KPIS;
  const keyName = (id) => ((keys.data || []).find((k) => k.client_id === id) || {}).name;
  const [refresh, setRefresh] = useState(0);
  const channels = useAsync(() => backend.run('channels.list', workspace.id), [workspace.id]);
  const params = channel ? { channel } : {};
  const data = useAsync(async () => {
    try {
      const opts = { period, params, ...(apikey ? { apikey } : {}) };
      const kpiResults = await Promise.all(kpis.map((k) => runQuery(workspace.id, k.id, { ...opts, compare: true })));
      const charts = await Promise.all(CHARTS.map((c) => runQuery(workspace.id, c.id, opts)));
      const [topChannels, topTopics, topKeys, byConnection, calls] = await Promise.all([
        runQuery(workspace.id, 'cloudapim_events_top_channels', opts),
        runQuery(workspace.id, 'cloudapim_events_top_topics', opts),
        runQuery(workspace.id, 'cloudapim_events_top_apikeys', opts),
        runQuery(workspace.id, 'cloudapim_events_by_connection', opts),
        runQuery(workspace.id, 'cloudapim_events_calls_by_channel', opts),
      ]);
      return { kpis: kpiResults, charts, topChannels, topTopics, topKeys, byConnection, calls };
    } catch (e) {
      if (e instanceof NoExporterError || (e && e.status === 503)) return { noExporter: true };
      throw e;
    }
  }, [workspace.id, period, channel, apikey, refresh]);
  const d = data.data || {};
  return (
    <div className="content">
      <PageHeader title="Activity" description="What went through this event API: events published and consumed, failures, latency, consumers, outages of the brokers.">
        <div className="row">
          <Select value={apikey} onChange={(v) => setQuery({ apikey: v })} placeholder="Every api key" options={(keys.data || []).map((k) => ({ value: k.client_id, label: k.name }))} />
          <Select value={channel} onChange={(v) => setQuery({ channel: v })} placeholder="Every channel" options={(channels.data || []).map((c) => ({ value: c.name, label: c.name }))} />
          <Select value={period} onChange={(v) => setQuery({ period: v })} options={PERIODS.map((p) => ({ value: p.value, label: p.label }))} />
          <button className="btn sm" onClick={() => setRefresh(refresh + 1)}>
            Refresh
          </button>
        </div>
      </PageHeader>
      <ErrorAlert error={data.error} />
      {data.loading && !data.data && <Loading />}
      {d.noExporter && (
        <>
          <div className="alert info mb">
            The history needs the user analytics of Otoroshi (an analytics exporter to PostgreSQL). Until then, here is what this node counted since it started.
          </div>
          <Live workspace={workspace} />
        </>
      )}
      {apikey && (
        <div className="alert info mb">
          The activity of the api key <strong>{keyName(apikey) || apikey}</strong>: its calls, and the events it published and consumed.{' '}
          <button className="btn sm ghost" onClick={() => setQuery({ apikey: null })}>
            Every api key
          </button>
        </div>
      )}
      {d.kpis && (
        <>
          <div className="grid cols-6 mb">
            {kpis.map((k, idx) => {
              const value = scalarOf(d.kpis[idx]);
              const previous = d.kpis[idx] && d.kpis[idx].compare && d.kpis[idx].compare.data ? Number(d.kpis[idx].compare.data.value) || 0 : null;
              return (
                <div key={k.id} className="card tight kpi">
                  <div className="label">{k.label}</div>
                  <div className="value">{k.format(value)}</div>
                  <Delta value={value} previous={previous} inverse={k.inverse} />
                </div>
              );
            })}
          </div>
          <div className="grid cols-2 mb">
            {CHARTS.map((c, idx) => {
              const series = seriesOf(d.charts[idx]);
              return (
                <div key={c.id} className="card">
                  <h2>{c.title}</h2>
                  <AreaChart series={series} bucket={d.charts[idx] && d.charts[idx].data && d.charts[idx].data.bucket} stacked={c.stacked} format={c.format} />
                </div>
              );
            })}
          </div>
          <div className="grid cols-3">
            {!apikey && (
              <Ranking
                title="Busiest api keys"
                items={itemsOf(d.topKeys).map((i) => ({ ...i, label: keyName(i.key) || i.label }))}
                onPick={(key) => setQuery({ apikey: key })}
              />
            )}
            <Ranking title="Busiest channels" items={itemsOf(d.topChannels)} onPick={(name) => setQuery({ channel: name })} />
            <Ranking title="Busiest topics" items={itemsOf(d.topTopics)} />
            <Ranking title="By broker" items={itemsOf(d.byConnection)} />
            <Ranking title="Calls by channel" items={itemsOf(d.calls)} />
          </div>
        </>
      )}
    </div>
  );
}
