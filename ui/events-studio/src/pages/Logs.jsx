import { useState } from 'react';
import { useWorkspace } from '../App';
import { Badge, ErrorAlert, Loading, MenuButton, PageHeader, Select, Tabs, useAsync, useToast } from '../components/ui';
import { Icon } from '../components/icons';
import { PeriodPicker, RefreshControl, useTimeView } from '../components/timeview';
import { backend } from '../lib/backend';
import { brokerLabel, STATE_KINDS } from '../lib/brokers';
import { itemsOf, NoExporterError, periodSlug, runQuery } from '../lib/analytics';
import { downloadCsv, exportName, isoDate } from '../lib/files';
import { fmtDate } from '../lib/format';
import { useQueryState } from '../lib/router';

const LIMIT = 200;

const pathOf = (url) => String(url || '').replace(/^https?:\/\/[^/]+/, '');

// why a call was answered with an error, as its gateway event says it (`—`: nothing)
const reasonOf = (c) => (c.error && c.error !== '—' ? c.error : '');

function Calls({ items, keyName, onApikey, onChannel, reasons = false }) {
  return (
    <div className="card flush">
      <div className="table-wrap">
        <table className="table logs-table">
          <thead>
            <tr>
              <th>When</th>
              <th>Call</th>
              <th>Channel</th>
              <th>Status</th>
              {reasons && <th>Error</th>}
              <th>Duration</th>
              <th>Api key</th>
              <th>From</th>
            </tr>
          </thead>
          <tbody>
            {items.length === 0 && (
              <tr>
                <td colSpan={reasons ? 8 : 7} className="faint">
                  No call over this period.
                </td>
              </tr>
            )}
            {items.map((c) => (
              <tr key={c.key}>
                <td className="small nowrap">{fmtDate(c.ts)}</td>
                <td className="mono small truncate" style={{ maxWidth: 360 }} title={c.url}>
                  {c.method} {pathOf(c.url)}
                </td>
                <td className="mono">
                  {c.channel && c.channel !== '—' ? (
                    <a href="#" onClick={(e) => (e.preventDefault(), onChannel(c.channel))} title="Only the calls of this channel">
                      {c.channel}
                    </a>
                  ) : (
                    c.channel
                  )}
                </td>
                <td title={reasonOf(c) || undefined}>
                  <Badge kind={Number(c.status) >= 400 ? 'negative' : 'positive'}>{c.status}</Badge>
                </td>
                {reasons && (
                  <td className="small truncate" style={{ maxWidth: 320 }} title={reasonOf(c)}>
                    {reasonOf(c)}
                  </td>
                )}
                <td className="small">{c.duration_ms} ms</td>
                <td className="small">
                  {c.apikey && c.apikey !== '—' ? (
                    <a href="#" onClick={(e) => (e.preventDefault(), onApikey(c.apikey))} title="Only the calls of this api key">
                      {keyName(c.apikey) || <span className="mono">{c.apikey}</span>}
                    </a>
                  ) : (
                    <span className="faint">—</span>
                  )}
                </td>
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
        <table className="table logs-table">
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

const TABS = ['calls', 'errors', 'states'];

export function LogsPage() {
  const { workspace } = useWorkspace();
  // the filters live in the url (`?tab=errors&apikey=<client id>&channel=orders&connection=<id>`), the period and the
  // auto reload too, and are remembered
  const [query, setQuery] = useQueryState();
  const { period, refresh: reload, setPeriod, setRefresh: setReload } = useTimeView('logs', query, setQuery, '24h');
  const tab = TABS.includes(query.tab) ? query.tab : 'calls';
  const apikey = query.apikey || '';
  const channel = query.channel || '';
  const connection = query.connection || '';
  const [refresh, setRefresh] = useState(0);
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

  // the calls know their channel: a broker is the channels it serves. The changes of state know their broker only
  const brokerChannels = connection ? channels.filter((c) => c.connection === connection).map((c) => c.name) : null;
  const callsParams = {
    top_n: LIMIT,
    ...(channel ? { channel } : {}),
    ...(brokerChannels ? { channels: brokerChannels.length ? brokerChannels.join(',') : '-' } : {}),
  };
  const statesParams = { top_n: LIMIT, ...(connection ? { connection } : {}) };

  const data = useAsync(async () => {
    if (!lists.data) return null;
    const opts = { period, nocache: refresh > 0, ...(apikey ? { apikey } : {}) };
    try {
      const [calls, errors, states] = await Promise.all([
        runQuery(workspace.id, 'cloudapim_events_recent_calls', { ...opts, params: callsParams }),
        runQuery(workspace.id, 'cloudapim_events_recent_calls', { ...opts, params: callsParams, err: true }),
        // a change of state is no one's call: the api key does not narrow them
        runQuery(workspace.id, 'cloudapim_events_connection_changes', { period, nocache: refresh > 0, params: statesParams }),
      ]);
      return { calls: itemsOf(calls), errors: itemsOf(errors), states: itemsOf(states) };
    } catch (e) {
      if (e instanceof NoExporterError || (e && e.status === 503)) return { noExporter: true };
      throw e;
    }
  }, [workspace.id, period, apikey, channel, connection, refresh, lists.data ? 1 : 0]);
  const d = data.data || {};

  const chips = [
    apikey && { key: 'apikey', value: keyName(apikey) || apikey, label: `Api key: ${keyName(apikey) || apikey}` },
    channel && { key: 'channel', value: channel, label: `Channel: ${channel}` },
    connection && { key: 'connection', value: connectionName(connection) || connection, label: `Broker: ${connectionName(connection) || connection}` },
  ].filter(Boolean);

  const exportCsv = () => {
    try {
      const name = exportName('logs', workspace.slug || workspace.id, tab, periodSlug(period), ...chips.map((c) => c.value));
      if (tab === 'states') {
        downloadCsv(
          name,
          [
            { label: 'at', value: (r) => isoDate(r.ts) },
            { label: 'broker', value: (r) => r.connection },
            { label: 'kind', value: (r) => r.broker },
            { label: 'state', value: (r) => r.state },
            { label: 'previous', value: (r) => r.previous },
            { label: 'node', value: (r) => r.node },
            { label: 'error', value: (r) => (r.error === '—' ? '' : r.error) },
          ],
          d.states || []
        );
      } else {
        downloadCsv(
          name,
          [
            { label: 'at', value: (r) => isoDate(r.ts) },
            { label: 'method', value: (r) => r.method },
            { label: 'path', value: (r) => pathOf(r.url) },
            { label: 'channel', value: (r) => r.channel },
            { label: 'status', value: (r) => Number(r.status) || r.status },
            { label: 'error', value: reasonOf },
            { label: 'duration_ms', value: (r) => Number(r.duration_ms) || 0 },
            { label: 'apikey', value: (r) => (r.apikey === '—' ? '' : r.apikey) },
            { label: 'apikey_name', value: (r) => keyName(r.apikey) || '' },
            { label: 'from', value: (r) => r.from },
          ],
          (tab === 'errors' ? d.errors : d.calls) || []
        );
      }
    } catch (e) {
      toast.error(e);
    }
  };

  return (
    <div className="content wide" style={{ maxWidth: 1400 }}>
      <PageHeader title="Logs" description="The latest calls of the channels, the ones answered with an error, and the changes of state of the brokers.">
        <Select
          className="sm"
          value={apikey}
          onChange={(v) => setQuery({ apikey: v })}
          placeholder="Every api key"
          options={[...keys.map((k) => ({ value: k.client_id, label: k.name })), ...(apikey && lists.data && !keyName(apikey) ? [{ value: apikey, label: apikey }] : [])]}
        />
        <Select className="sm" value={channel} onChange={(v) => setQuery({ channel: v })} placeholder="Every channel" options={channels.map((c) => ({ value: c.name, label: c.name }))} />
        <Select
          className="sm"
          value={connection}
          onChange={(v) => setQuery({ connection: v })}
          placeholder="Every broker"
          options={connections.map((c) => ({ value: c.id, label: `${c.name} (${brokerLabel(c.broker)})` }))}
        />
        <PeriodPicker value={period} onChange={setPeriod} />
        <RefreshControl {...reload} onChange={setReload} onRefresh={() => setRefresh((r) => r + 1)} busy={data.loading} loadedAt={data.loadedAt} />
        <button className="btn sm" onClick={exportCsv} disabled={!d.calls} title={`Download the ${tab === 'states' ? 'changes of state' : tab} shown, with the filters of the page`}>
          <Icon name="download" />
          Export CSV
        </button>
      </PageHeader>
      {chips.length > 0 && (
        <div className="filter-chips">
          <span className="muted small">Showing the logs of</span>
          {chips.map((c) => (
            <button key={c.key} className="chip" onClick={() => setQuery({ [c.key]: null })} title="Remove this filter">
              {c.label}
              <Icon name="x" />
            </button>
          ))}
          {apikey && <span className="faint small">The changes of state of the brokers are no one's calls: the api key does not narrow them.</span>}
        </div>
      )}
      <ErrorAlert error={data.error || lists.error} />
      {(lists.loading || data.loading) && !data.data && <Loading />}
      {d.noExporter && <div className="alert info">The logs need the user analytics of Otoroshi (an analytics exporter to PostgreSQL).</div>}
      {d.calls && (
        <>
          <Tabs
            value={tab}
            onChange={(v) => setQuery({ tab: v === 'calls' ? null : v })}
            tabs={[
              { value: 'calls', label: `Calls (${d.calls.length}${d.calls.length >= LIMIT ? '+' : ''})` },
              { value: 'errors', label: `Errors (${d.errors.length}${d.errors.length >= LIMIT ? '+' : ''})` },
              { value: 'states', label: `Brokers (${d.states.length}${d.states.length >= LIMIT ? '+' : ''})` },
            ]}
          />
          <div style={{ marginTop: 14 }}>
            {tab === 'calls' && <Calls items={d.calls} keyName={keyName} onApikey={(v) => setQuery({ apikey: v })} onChannel={(v) => setQuery({ channel: v })} />}
            {tab === 'errors' && <Calls items={d.errors} reasons keyName={keyName} onApikey={(v) => setQuery({ apikey: v })} onChannel={(v) => setQuery({ channel: v })} />}
            {tab === 'states' && <States items={d.states} />}
          </div>
        </>
      )}
    </div>
  );
}
