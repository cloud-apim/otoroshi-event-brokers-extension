import { useState } from 'react';
import { useWorkspace } from '../App';
import { AreaChart } from '../components/charts';
import { Badge, ErrorAlert, Loading, MenuButton, PageHeader, Select, Tabs, useAsync, useToast } from '../components/ui';
import { Icon } from '../components/icons';
import { PeriodPicker, RefreshControl, useTimeView } from '../components/timeview';
import { backend } from '../lib/backend';
import { brokerLabel, STATE_KINDS } from '../lib/brokers';
import { itemsOf, NoExporterError, periodSlug, periodSpan, runQuery, scalarOf, seriesOf } from '../lib/analytics';
import { downloadCsv, exportName, isoDate } from '../lib/files';
import { fmtDate, fmtInt, fmtMs, fmtNumber } from '../lib/format';
import { useQueryState } from '../lib/router';

// The activity of a workspace, by theme: one tab per way of looking at the traffic (its consumers, its channels, its
// brokers, its topics, its events, how they are reached, its webhooks, its http calls). The filters apply to every
// tab: the api key, the channel and the broker from the selects, the rest by clicking a row of a breakdown.

const TABS = [
  { value: 'overview', label: 'Overview' },
  { value: 'consumers', label: 'Consumers' },
  { value: 'channels', label: 'Channels' },
  { value: 'brokers', label: 'Brokers' },
  { value: 'topics', label: 'Topics' },
  { value: 'events', label: 'Events' },
  { value: 'access', label: 'Access' },
  { value: 'webhooks', label: 'Webhooks' },
  { value: 'calls', label: 'Calls' },
];

// what the clicks of the breakdowns narrow the activity to, with how a chip names it
const DRILLS = {
  topic: 'Topic',
  type: 'Type',
  content_type: 'Content type',
  access: 'Access',
  webhook: 'Webhook',
};

export const ACCESS_LABELS = {
  http: 'HTTP (POST)',
  ndjson: 'JSON lines (GET)',
  sse: 'Server-sent events',
  websocket: 'Websocket',
  request: 'Request reply',
  webhook: 'Webhooks',
  exporter: 'Data exporter',
  workflow: 'Workflows',
  admin: 'Admin api',
};

const pct = (v) => `${(Number(v) || 0).toFixed(2)}%`;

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

function Kpis({ items }) {
  return (
    <div className={`grid cols-${Math.min(6, items.length)} mb`}>
      {items.map((k) => {
        const value = scalarOf(k.res);
        const previous = k.res && k.res.compare && k.res.compare.data ? Number(k.res.compare.data.value) || 0 : null;
        return (
          <div key={k.label} className="card tight kpi">
            <div className="label">{k.label}</div>
            <div className="value">{(k.format || fmtInt)(value)}</div>
            <Delta value={value} previous={previous} inverse={k.inverse} />
          </div>
        );
      })}
    </div>
  );
}

function Chart({ title, res, stacked = false, format = fmtNumber, rename }) {
  // a value of a dimension that counted nothing of this measure (an access that only read, for the published) is
  // left out: stacked, it would hide the ones under it
  const series = seriesOf(res)
    .filter((s, _, all) => all.length === 1 || s.points.some((p) => Number(p.value) !== 0))
    .map((s) => (rename ? { ...s, name: rename(s.name) } : s));
  return (
    <div className="card">
      <h2>{title}</h2>
      <AreaChart series={series} bucket={res && res.data && res.data.bucket} stacked={stacked} format={format} />
    </div>
  );
}

function Ranking({ title, items, format = fmtInt, onPick, labelOf }) {
  const max = Math.max(1, ...items.map((i) => Number(i.value) || 0));
  return (
    <div className="card">
      <h2>{title}</h2>
      {items.length === 0 && (
        <p className="faint small" style={{ marginTop: 8 }}>
          Nothing over this period.
        </p>
      )}
      <div style={{ marginTop: 10 }}>
        {items.map((i) => (
          <div key={i.key} style={{ marginBottom: 8, cursor: onPick ? 'pointer' : 'default' }} onClick={onPick ? () => onPick(i.key) : undefined} title={onPick ? 'Narrow the activity to it' : undefined}>
            <div className="row between small">
              <span className="mono truncate">{(labelOf && labelOf(i.key)) || i.label || i.key}</span>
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

// the figures of a breakdown: the traffic ones, or the ones of the webhooks
const TRAFFIC_COLUMNS = [
  { key: 'published', label: 'Published' },
  { key: 'consumed', label: 'Consumed' },
  { key: 'refused', label: 'Refused' },
  { key: 'failure_rate', label: 'Failure rate', format: pct },
  { key: 'latency_ms', label: 'Latency', format: fmtMs },
  { key: 'subscriptions', label: 'Subscriptions' },
  { key: 'bytes_in', label: 'Bytes in', format: fmtNumber },
  { key: 'bytes_out', label: 'Bytes out', format: fmtNumber },
];

const DELIVERY_COLUMNS = [
  { key: 'consumed', label: 'Read' },
  { key: 'delivered', label: 'Delivered' },
  { key: 'delivery_retried', label: 'Retried' },
  { key: 'delivery_failed', label: 'Given up' },
  { key: 'dead_lettered', label: 'Dead-lettered' },
];

function Breakdown({ title, description, res, columns = TRAFFIC_COLUMNS, onPick, labelOf, name = 'Name' }) {
  const rows = itemsOf(res);
  return (
    <div className="card flush mb">
      <div style={{ padding: '18px 22px 6px' }}>
        <h2>{title}</h2>
        {description && (
          <p className="muted small" style={{ marginTop: 4 }}>
            {description}
          </p>
        )}
      </div>
      <div className="table-wrap">
        <table className="table">
          <thead>
            <tr>
              <th>{name}</th>
              {columns.map((c) => (
                <th key={c.key}>{c.label}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {rows.length === 0 && (
              <tr>
                <td colSpan={columns.length + 1} className="faint">
                  Nothing over this period.
                </td>
              </tr>
            )}
            {rows.map((r) => (
              <tr key={String(r.key)} style={{ cursor: onPick && r.key !== null ? 'pointer' : 'default' }} onClick={onPick && r.key !== null ? () => onPick(r.key) : undefined}>
                <td className="mono">{(labelOf && labelOf(r.key)) || r.label}</td>
                {columns.map((c) => (
                  <td key={c.key}>{(c.format || fmtInt)(r[c.key])}</td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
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

// what can be downloaded, for the period and the filters of the page: a breakdown by each dimension, and the events
// bucket by bucket
const num = (field) => (row) => Number(row[field]) || 0;
const BREAKDOWN_EXPORTS = [
  ['apikey', 'By api key'],
  ['channel', 'By channel'],
  ['connection', 'By broker'],
  ['topic', 'By topic'],
  ['type', 'By type of event'],
  ['content_type', 'By content type'],
  ['access', 'By access'],
  ['webhook', 'By webhook'],
  ['node', 'By Otoroshi node'],
];
const BREAKDOWN_COLUMNS = (by) => [
  { label: by, value: (r) => r.key },
  { label: 'name', value: (r) => r.label },
  ...['published', 'consumed', 'refused', 'failure_rate', 'latency_ms', 'subscriptions', 'bytes_in', 'bytes_out', 'delivered', 'delivery_retried', 'delivery_failed', 'dead_lettered'].map((f) => ({
    label: f,
    value: num(f),
  })),
];
// the series of the queries, as the columns of the export
const TIME_QUERIES = [
  ['cloudapim_events_traffic_over_time', { published: 'published', consumed: 'consumed', refused: 'refused' }],
  ['cloudapim_events_bytes_over_time', { in: 'bytes_in', out: 'bytes_out' }],
  ['cloudapim_events_webhook_deliveries_over_time', { delivered: 'delivered', retried: 'delivery_retried', failed: 'delivery_failed', 'dead lettered': 'dead_lettered' }],
];
const TIME_COLUMNS = [{ label: 'from', value: (r) => isoDate(r.ts) }, ...TIME_QUERIES.flatMap(([, fields]) => Object.values(fields)).map((f) => ({ label: f, value: num(f) }))];
const exportBucket = (period) => (periodSpan(period) <= 3600000 ? '5m' : periodSpan(period) <= 86400000 ? '1h' : '1d');
const EXPORT_LABELS = { '5m': 'Events every 5 minutes', '1h': 'Events per hour', '1d': 'Events per day' };

// the series of several timeseries results, merged bucket by bucket: `[[result, { series name: field }]]`
function mergeSeries(results) {
  const rows = new Map();
  results.forEach(([res, fields]) =>
    seriesOf(res)
      .filter((s) => fields[s.name])
      .forEach((s) =>
        s.points.forEach((p) => {
          const row = rows.get(p.ts) || { ts: p.ts };
          row[fields[s.name]] = Number(p.value) || 0;
          rows.set(p.ts, row);
        })
      )
  );
  return [...rows.values()].sort((a, b) => a.ts - b.ts);
}

/**
 * what each tab asks: kpis, breakdowns (`cloudapim_events_breakdown` by a dimension), charts and rankings. `calls`:
 * a query of the http calls (narrowed by channel only), `connections`: one of the states of the brokers (by broker only)
 */
const PLAN = {
  overview: {
    kpis: [
      { id: 'cloudapim_events_published_total', label: 'Published' },
      { id: 'cloudapim_events_consumed_total', label: 'Consumed' },
      { id: 'cloudapim_events_publish_failed_total', label: 'Refused', inverse: true },
      { id: 'cloudapim_events_publish_failure_rate', label: 'Failure rate', format: pct, inverse: true },
      { id: 'cloudapim_events_publish_latency_avg', label: 'Publish latency', format: fmtMs, inverse: true },
      { id: 'cloudapim_events_calls_total', label: 'Calls', calls: true },
    ],
    charts: [
      { id: 'cloudapim_events_traffic_over_time', title: 'Events over time' },
      { id: 'cloudapim_events_series_by', title: 'Busiest channels', params: { by: 'channel' }, stacked: true },
      { id: 'cloudapim_events_subscribers_over_time', title: 'Open subscriptions', format: fmtInt },
      { id: 'cloudapim_events_publish_latency_over_time', title: 'Publish latency', format: fmtMs },
    ],
    rankings: [
      { id: 'cloudapim_events_top_apikeys', title: 'Busiest api keys', drill: 'apikey' },
      { id: 'cloudapim_events_top_channels', title: 'Busiest channels', drill: 'channel' },
      { id: 'cloudapim_events_top_topics', title: 'Busiest topics', drill: 'topic' },
    ],
  },
  consumers: {
    kpis: [
      { id: 'cloudapim_events_published_total', label: 'Published' },
      { id: 'cloudapim_events_consumed_total', label: 'Consumed' },
      { id: 'cloudapim_events_calls_total', label: 'Calls', calls: true },
      { id: 'cloudapim_events_calls_errors_total', label: 'Calls in error', calls: true, inverse: true },
    ],
    breakdowns: [{ by: 'apikey', title: 'Api keys', name: 'Api key', description: 'What each consumer published and consumed. Click one to narrow the activity to it.', drill: 'apikey' }],
    charts: [
      { id: 'cloudapim_events_series_by', title: 'Events by api key', params: { by: 'apikey' }, stacked: true },
      { id: 'cloudapim_events_series_by', title: 'Published by api key', params: { by: 'apikey', measure: 'published' } },
    ],
    rankings: [{ id: 'cloudapim_events_calls_by_apikey', title: 'Calls by api key', calls: true, drill: 'apikey' }],
  },
  channels: {
    breakdowns: [{ by: 'channel', title: 'Channels', name: 'Channel', description: 'What went through each channel. Click one to narrow the activity to it.', drill: 'channel' }],
    charts: [
      { id: 'cloudapim_events_series_by', title: 'Events by channel', params: { by: 'channel' }, stacked: true },
      { id: 'cloudapim_events_series_by', title: 'Refused by channel', params: { by: 'channel', measure: 'refused' } },
    ],
    rankings: [
      { id: 'cloudapim_events_calls_by_channel', title: 'Calls by channel', calls: true, drill: 'channel' },
      { id: 'cloudapim_events_calls_errors_by_channel', title: 'Calls in error by channel', calls: true, drill: 'channel' },
    ],
  },
  brokers: {
    kpis: [
      { id: 'cloudapim_events_connection_outages_total', label: 'Broker outages', inverse: true, connections: true },
      { id: 'cloudapim_events_publish_latency_avg', label: 'Publish latency', format: fmtMs, inverse: true },
      { id: 'cloudapim_events_publish_latency_max', label: 'Slowest publish', format: fmtMs, inverse: true },
      { id: 'cloudapim_events_publish_failure_rate', label: 'Failure rate', format: pct, inverse: true },
    ],
    breakdowns: [
      { by: 'connection', title: 'Brokers', name: 'Broker', description: 'What went through each connection. Click one to narrow the activity to it.', drill: 'connection' },
      { by: 'broker', title: 'Kinds of broker', name: 'Kind' },
      { by: 'node', title: 'Otoroshi nodes', name: 'Node' },
    ],
    charts: [
      { id: 'cloudapim_events_series_by', title: 'Events by broker', params: { by: 'connection' }, stacked: true },
      { id: 'cloudapim_events_connection_outages_over_time', title: 'Outages', connections: true, format: fmtInt },
    ],
    states: true,
  },
  topics: {
    breakdowns: [{ by: 'topic', title: 'Topics', name: 'Topic', description: 'Topics, queues, streams and addresses. Click one to narrow the activity to it.', drill: 'topic' }],
    charts: [
      { id: 'cloudapim_events_series_by', title: 'Events by topic', params: { by: 'topic' }, stacked: true },
      { id: 'cloudapim_events_series_by', title: 'Bytes by topic', params: { by: 'topic', measure: 'bytes' } },
    ],
  },
  events: {
    breakdowns: [
      { by: 'type', title: 'Types of event', name: 'Type', description: 'The type of the cloudevents. Click one to narrow the activity to it.', drill: 'type' },
      { by: 'content_type', title: 'Content types', name: 'Content type', description: 'The media type of the data of the events. Click one to narrow the activity to it.', drill: 'content_type' },
    ],
    charts: [
      { id: 'cloudapim_events_series_by', title: 'Events by type', params: { by: 'type' }, stacked: true },
      { id: 'cloudapim_events_series_by', title: 'Events by content type', params: { by: 'content_type' }, stacked: true },
    ],
  },
  access: {
    breakdowns: [{ by: 'access', title: 'Ways in and out', name: 'Access', description: 'How the events were published and read. Click one to narrow the activity to it.', drill: 'access', labels: ACCESS_LABELS }],
    charts: [
      { id: 'cloudapim_events_series_by', title: 'Published by access', params: { by: 'access', measure: 'published' }, stacked: true, labels: ACCESS_LABELS },
      { id: 'cloudapim_events_series_by', title: 'Consumed by access', params: { by: 'access', measure: 'consumed' }, stacked: true, labels: ACCESS_LABELS },
    ],
  },
  webhooks: {
    kpis: [
      { id: 'cloudapim_events_webhook_delivered_total', label: 'Delivered' },
      { id: 'cloudapim_events_webhook_failed_total', label: 'Given up', inverse: true },
    ],
    breakdowns: [{ by: 'webhook', title: 'Webhooks', name: 'Webhook', columns: DELIVERY_COLUMNS, description: 'What each webhook read and delivered. Click one to narrow the activity to it.', drill: 'webhook' }],
    charts: [
      { id: 'cloudapim_events_webhook_deliveries_over_time', title: 'Deliveries', stacked: true },
      { id: 'cloudapim_events_series_by', title: 'Delivered by webhook', params: { by: 'webhook', measure: 'delivered' } },
    ],
  },
  calls: {
    kpis: [
      { id: 'cloudapim_events_calls_total', label: 'Calls', calls: true },
      { id: 'cloudapim_events_calls_errors_total', label: 'Calls in error', calls: true, inverse: true },
    ],
    charts: [
      { id: 'cloudapim_events_calls_over_time', title: 'Calls over time', calls: true },
      { id: 'cloudapim_events_calls_duration_over_time', title: 'Call duration', calls: true, format: fmtMs },
    ],
    rankings: [
      { id: 'cloudapim_events_calls_by_status', title: 'Calls by status', calls: true },
      { id: 'cloudapim_events_calls_by_channel', title: 'Calls by channel', calls: true, drill: 'channel' },
      { id: 'cloudapim_events_calls_by_apikey', title: 'Calls by api key', calls: true, drill: 'apikey' },
    ],
  },
};

export function ActivityPage() {
  const { workspace } = useWorkspace();
  // the filters live in the url (`?tab=consumers&apikey=<client id>&period=24h&auto=true&every=30`), so a view can be
  // linked to (the chart button of the api keys) and shared as it is; the period and the auto reload are remembered
  const [query, setQuery] = useQueryState();
  const { period, refresh: reload, setPeriod, setRefresh: setReload } = useTimeView('activity', query, setQuery, '24h');
  const tab = TABS.some((t) => t.value === query.tab) ? query.tab : 'overview';
  const [refresh, setRefresh] = useState(0);
  const [exporting, setExporting] = useState(false);
  const toast = useToast();
  const lists = useAsync(async () => {
    const [channels, keys, connections] = await Promise.all([
      backend.run('channels.list', workspace.id),
      backend.run('keys.list', workspace.id).catch(() => []),
      backend.run('connections.list', workspace.id).catch(() => []),
    ]);
    return { channels, keys, connections };
  }, [workspace.id]);
  const { channels = [], keys = [], connections = [] } = lists.data || {};
  const keyName = (id) => (keys.find((k) => k.client_id === id) || {}).name;
  const connectionName = (id) => (connections.find((c) => c.id === id) || {}).name;

  // the filters: the selects, and what a click narrowed the activity to
  const filters = {
    apikey: query.apikey || '',
    channel: query.channel || '',
    connection: query.connection || '',
    ...Object.fromEntries(Object.keys(DRILLS).map((k) => [k, query[k] || ''])),
  };
  const trafficParams = Object.fromEntries(['channel', 'connection', ...Object.keys(DRILLS)].filter((k) => filters[k]).map((k) => [k, filters[k]]));
  // the calls know their channel only: a broker is the channels it serves
  const brokerChannels = filters.connection ? channels.filter((c) => c.connection === filters.connection).map((c) => c.name) : null;
  const callsParams = { ...(filters.channel ? { channel: filters.channel } : {}), ...(brokerChannels ? { channels: brokerChannels.length ? brokerChannels.join(',') : '-' } : {}) };
  const connectionParams = filters.connection ? { connection: filters.connection } : {};

  const plan = PLAN[tab];
  // what a query of the page is asked with: the period, and the filters it understands
  const opts = (extra = {}, kind = {}) => ({
    period,
    nocache: refresh > 0,
    params: { ...(kind.calls ? callsParams : kind.connections ? connectionParams : trafficParams), ...extra },
    ...(filters.apikey && !kind.connections ? { apikey: filters.apikey } : {}),
  });
  const data = useAsync(async () => {
    try {
      const [kpis, charts, breakdowns, rankings, states] = await Promise.all([
        Promise.all((plan.kpis || []).map((k) => runQuery(workspace.id, k.id, { ...opts({}, k), compare: true }))),
        Promise.all((plan.charts || []).map((c) => runQuery(workspace.id, c.id, opts(c.params || {}, c)))),
        Promise.all((plan.breakdowns || []).map((b) => runQuery(workspace.id, 'cloudapim_events_breakdown', opts({ by: b.by, top_n: 50 })))),
        Promise.all((plan.rankings || []).map((r) => runQuery(workspace.id, r.id, opts({ top_n: 10 }, r)))),
        plan.states ? runQuery(workspace.id, 'cloudapim_events_connection_changes', opts({ top_n: 20 }, { connections: true })) : null,
      ]);
      return { kpis, charts, breakdowns, rankings, states };
    } catch (e) {
      if (e instanceof NoExporterError || (e && e.status === 503)) return { noExporter: true };
      throw e;
    }
  }, [workspace.id, period, tab, JSON.stringify(filters), refresh, lists.data ? 1 : 0]);
  const d = data.data || {};

  const exportCsv = async (kind) => {
    setExporting(true);
    const name = (what) => exportName('activity', workspace.slug || workspace.id, what, periodSlug(period), ...chips.map((c) => c.value));
    try {
      if (kind === 'time') {
        const bucket = exportBucket(period);
        const results = await Promise.all(TIME_QUERIES.map(([id, fields]) => runQuery(workspace.id, id, { ...opts(), bucket }).then((res) => [res, fields])));
        downloadCsv(name(`per-${bucket}`), TIME_COLUMNS, mergeSeries(results));
      } else {
        const rows = itemsOf(await runQuery(workspace.id, 'cloudapim_events_breakdown', opts({ by: kind, top_n: 1000 })));
        downloadCsv(name(`by-${kind}`), BREAKDOWN_COLUMNS(kind), rows);
      }
    } catch (e) {
      toast.error(e);
    } finally {
      setExporting(false);
    }
  };

  const drill = (kind) => (value) => setQuery({ [kind]: value });
  // how a key of a breakdown or a ranking reads
  const labelFor = (kind, labels) => (key) => {
    if (kind === 'apikey') return keyName(key);
    if (kind === 'connection') return connectionName(key);
    if (labels) return labels[key];
    return null;
  };
  const chips = [
    filters.apikey && { key: 'apikey', value: keyName(filters.apikey) || filters.apikey, label: `Api key: ${keyName(filters.apikey) || filters.apikey}` },
    filters.channel && { key: 'channel', value: filters.channel, label: `Channel: ${filters.channel}` },
    filters.connection && { key: 'connection', value: connectionName(filters.connection) || filters.connection, label: `Broker: ${connectionName(filters.connection) || filters.connection}` },
    ...Object.entries(DRILLS)
      .filter(([k]) => filters[k])
      .map(([k, label]) => ({ key: k, value: filters[k], label: `${label}: ${k === 'access' ? ACCESS_LABELS[filters[k]] || filters[k] : filters[k]}` })),
  ].filter(Boolean);

  return (
    <div className="content wide" style={{ maxWidth: 1400 }}>
      <PageHeader title="Activity" description="What went through this event API, by theme: its consumers, its channels, its brokers, its topics, its events, how they are reached, its webhooks, its calls.">
        <Select
          className="sm"
          value={filters.apikey}
          onChange={(v) => setQuery({ apikey: v })}
          placeholder="Every api key"
          options={[...keys.map((k) => ({ value: k.client_id, label: k.name })), ...(filters.apikey && lists.data && !keyName(filters.apikey) ? [{ value: filters.apikey, label: filters.apikey }] : [])]}
        />
        <Select className="sm" value={filters.channel} onChange={(v) => setQuery({ channel: v })} placeholder="Every channel" options={channels.map((c) => ({ value: c.name, label: c.name }))} />
        <Select
          className="sm"
          value={filters.connection}
          onChange={(v) => setQuery({ connection: v })}
          placeholder="Every broker"
          options={connections.map((c) => ({ value: c.id, label: `${c.name} (${brokerLabel(c.broker)})` }))}
        />
        <PeriodPicker value={period} onChange={setPeriod} />
        <RefreshControl {...reload} onChange={setReload} onRefresh={() => setRefresh((r) => r + 1)} busy={data.loading} loadedAt={data.loadedAt} />
        <MenuButton
          icon="download"
          label={exporting ? 'Exporting…' : 'Export CSV'}
          title="Download the activity of the period, with the filters of the page"
          disabled={exporting}
          minWidth={230}
          items={[...BREAKDOWN_EXPORTS.map(([by, label]) => ({ label, onClick: () => exportCsv(by) })), { label: EXPORT_LABELS[exportBucket(period)], onClick: () => exportCsv('time') }]}
        />
      </PageHeader>
      {chips.length > 0 && (
        <div className="filter-chips">
          <span className="muted small">Showing the activity of</span>
          {chips.map((c) => (
            <button key={c.key} className="chip" onClick={() => setQuery({ [c.key]: null })} title="Remove this filter">
              {c.label}
              <Icon name="x" />
            </button>
          ))}
          {chips.length > 1 && (
            <button className="btn sm ghost" onClick={() => setQuery(Object.fromEntries(chips.map((c) => [c.key, null])))}>
              Clear the filters
            </button>
          )}
          {Object.keys(DRILLS).some((k) => filters[k]) && <span className="faint small">The calls follow the api key, the channel and the broker only.</span>}
        </div>
      )}
      <Tabs value={tab} onChange={(v) => setQuery({ tab: v === 'overview' ? null : v })} tabs={TABS} />
      <div style={{ marginTop: 14 }}>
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
        {d.kpis && (
          <>
            {plan.kpis && <Kpis items={plan.kpis.map((k, idx) => ({ ...k, res: d.kpis[idx] }))} />}
            {(plan.breakdowns || []).map((b, idx) => (
              <Breakdown
                key={b.by}
                title={b.title}
                name={b.name}
                description={b.description}
                res={d.breakdowns[idx]}
                columns={b.columns}
                onPick={b.drill ? drill(b.drill) : undefined}
                labelOf={labelFor(b.by, b.labels)}
              />
            ))}
            {plan.charts && (
              <div className="grid cols-2 mb">
                {plan.charts.map((c, idx) => (
                  <Chart key={`${c.id}-${idx}`} title={c.title} res={d.charts[idx]} stacked={c.stacked} format={c.format} rename={c.labels ? (n) => c.labels[n] || n : undefined} />
                ))}
              </div>
            )}
            {plan.rankings && (
              <div className={`grid cols-${Math.min(3, plan.rankings.length)} mb`}>
                {plan.rankings.map((r, idx) => (
                  <Ranking key={r.id} title={r.title} items={itemsOf(d.rankings[idx])} onPick={r.drill ? drill(r.drill) : undefined} labelOf={labelFor(r.drill)} />
                ))}
              </div>
            )}
            {plan.states && d.states && (
              <div className="card flush">
                <div style={{ padding: '18px 22px 6px' }}>
                  <h2>Changes of state</h2>
                </div>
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
                      {itemsOf(d.states).length === 0 && (
                        <tr>
                          <td colSpan={6} className="faint">
                            No change of state over this period.
                          </td>
                        </tr>
                      )}
                      {itemsOf(d.states).map((s) => (
                        <tr key={s.key}>
                          <td className="small nowrap">{fmtDate(s.ts)}</td>
                          <td>{s.connection}</td>
                          <td>
                            <Badge kind={STATE_KINDS[s.state] || ''}>{s.state}</Badge>
                          </td>
                          <td className="small">{s.previous}</td>
                          <td className="small mono">{s.node}</td>
                          <td className="small">{s.error === '—' ? '' : s.error}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            )}
          </>
        )}
      </div>
    </div>
  );
}
