import { useEffect, useRef, useState } from 'react';
import { useCan, useWorkspace } from '../App';
import { Badge, Empty, ErrorAlert, Field, Loading, PageHeader, Segmented, Select, TextArea, TextInput, useAsync } from '../components/ui';
import { Icon } from '../components/icons';
import { request } from '../lib/api';
import { backend } from '../lib/backend';
import { useQueryState } from '../lib/router';
import { dataOf, readEvents } from '../lib/sse';

const MAX_EVENTS = 200;

function EventView({ event }) {
  const [open, setOpen] = useState(false);
  const body = typeof event.payload === 'string' ? event.payload : JSON.stringify(event.payload, null, 2);
  const ce = typeof event.payload === 'object' && event.payload ? event.payload : {};
  return (
    <div className="card tight" style={{ marginBottom: 8, cursor: 'pointer' }} onClick={() => setOpen(!open)}>
      <div className="row between">
        <span className="mono small truncate">{ce.type || event.type || 'event'}</span>
        <span className="faint small">{new Date(event.at).toLocaleTimeString()}</span>
      </div>
      <pre className="mono small" style={{ marginTop: 6, whiteSpace: 'pre-wrap', maxHeight: open ? 'none' : 90, overflow: 'hidden' }}>
        {open ? body : JSON.stringify(ce.data !== undefined ? ce.data : ce.data_base64 !== undefined ? ce.data_base64 : event.payload)}
      </pre>
    </div>
  );
}

function Publish({ workspace, channel }) {
  const [type, setType] = useState('com.example.event');
  const [subject, setSubject] = useState('');
  const [contentType, setContentType] = useState('application/json');
  const [data, setData] = useState('{\n  "hello": "world"\n}');
  const [results, setResults] = useState(null);
  const [error, setError] = useState(null);
  const [sending, setSending] = useState(false);
  const send = () => {
    setSending(true);
    setError(null);
    const headers = { 'ce-type': type, ...(subject ? { 'ce-subject': subject } : {}) };
    request('POST', backend.urls.proxy(workspace.id, `/channels/${encodeURIComponent(channel.name)}/events`), data, { headers, contentType, raw: true })
      .then(async (res) => {
        const text = await res.text();
        if (!res.ok) throw new Error(`${res.status} - ${text}`);
        setResults(
          text
            .split('\n')
            .filter(Boolean)
            .map((l) => {
              try {
                return JSON.parse(l);
              } catch (e) {
                return { raw: l };
              }
            })
        );
      })
      .catch(setError)
      .finally(() => setSending(false));
  };
  return (
    <div className="card">
      <div className="card-title">
        <h2>Publish</h2>
        <button className="btn primary sm" disabled={sending} onClick={send}>
          <Icon name="send" />
          {sending ? 'Publishing…' : 'Publish'}
        </button>
      </div>
      <div className="form-grid">
        <Field label="Type (ce-type)">
          <TextInput value={type} onChange={setType} />
        </Field>
        <Field label="Subject (ce-subject)">
          <TextInput value={subject} onChange={setSubject} placeholder="order-42" />
        </Field>
      </div>
      <Field label="Content type">
        <Select
          value={contentType}
          onChange={setContentType}
          options={[
            { value: 'application/json', label: 'application/json: the data of one event' },
            { value: 'text/plain', label: 'text/plain: the data of one event' },
            { value: 'application/cloudevents+json', label: 'application/cloudevents+json: a structured event' },
            { value: 'application/cloudevents-batch+json', label: 'application/cloudevents-batch+json: a batch' },
          ]}
        />
      </Field>
      <Field label="Body">
        <TextArea className="mono" rows={8} value={data} onChange={setData} />
      </Field>
      <ErrorAlert error={error} />
      {results &&
        results.map((r, idx) => (
          <div key={idx} className={`alert ${r.published ? 'success' : 'error'}`} style={{ marginTop: 6 }}>
            {r.published ? `Published${r.id ? `: ${r.id}` : ''}` : `Refused: ${r.error_description || r.error || JSON.stringify(r)}`}
          </div>
        ))}
    </div>
  );
}

function Tail({ workspace, channel }) {
  const [events, setEvents] = useState([]);
  const [state, setState] = useState('stopped');
  const [error, setError] = useState(null);
  const controller = useRef(null);
  useEffect(() => () => controller.current && controller.current.abort(), []);
  useEffect(() => {
    if (controller.current) controller.current.abort();
    setEvents([]);
    setState('stopped');
  }, [channel.name]);
  const start = () => {
    setError(null);
    setState('connecting');
    const ctrl = new AbortController();
    controller.current = ctrl;
    readEvents(backend.urls.proxy(workspace.id, `/channels/${encodeURIComponent(channel.name)}/events`), {
      signal: ctrl.signal,
      onOpen: () => setState('live'),
      onEvent: (e) => setEvents((all) => [{ at: Date.now(), type: e.event, payload: dataOf(e) }, ...all].slice(0, MAX_EVENTS)),
    })
      .then(() => setState('stopped'))
      .catch((e) => {
        if (e.name !== 'AbortError') setError(e);
        setState('stopped');
      });
  };
  const stop = () => {
    if (controller.current) controller.current.abort();
    setState('stopped');
  };
  return (
    <div className="card">
      <div className="card-title">
        <h2>
          Live{' '}
          {state === 'live' && (
            <Badge kind="positive" dot>
              listening
            </Badge>
          )}
          {state === 'connecting' && <Badge kind="warning">connecting</Badge>}
        </h2>
        <div className="row">
          <button className="btn sm" onClick={() => setEvents([])} disabled={events.length === 0}>
            Clear
          </button>
          {state === 'stopped' ? (
            <button className="btn sm primary" onClick={start}>
              <Icon name="play" />
              Listen
            </button>
          ) : (
            <button className="btn sm" onClick={stop}>
              <Icon name="stop" />
              Stop
            </button>
          )}
        </div>
      </div>
      <p className="muted small mb">
        Reads the channel the way a caller does (server-sent events): in a group, or from a queue, it takes its share of the events.
      </p>
      <ErrorAlert error={error} />
      {events.length === 0 && <div className="faint small">{state === 'live' ? 'Waiting for events…' : 'Not listening.'}</div>}
      <div style={{ maxHeight: 520, overflow: 'auto' }}>
        {events.map((e, idx) => (
          <EventView key={`${e.at}-${idx}`} event={e} />
        ))}
      </div>
    </div>
  );
}

function Peek({ workspace, channel }) {
  const [from, setFrom] = useState('earliest');
  const [result, setResult] = useState(null);
  const [error, setError] = useState(null);
  const [loading, setLoading] = useState(false);
  const peek = () => {
    setLoading(true);
    setError(null);
    backend
      .run('channels.peek', workspace.id, { name: channel.name, query: { take: 20, within: 3000, from } })
      .then(setResult)
      .catch(setError)
      .finally(() => setLoading(false));
  };
  return (
    <div className="card">
      <div className="card-title">
        <h2>Peek</h2>
        <div className="row">
          <Segmented
            value={from}
            onChange={setFrom}
            options={[
              { value: 'earliest', label: 'From the start' },
              { value: 'latest', label: 'New ones' },
            ]}
          />
          <button className="btn sm" onClick={peek} disabled={loading}>
            <Icon name="eye" />
            {loading ? 'Peeking…' : 'Peek'}
          </button>
        </div>
      </div>
      <p className="muted small mb">What the channel holds, without taking it: nothing is acked, outside of any group. Up to 20 events, 3 seconds.</p>
      <ErrorAlert error={error} />
      {result && result.events.length === 0 && <div className="faint small">Nothing came.</div>}
      {result && result.events.map((e, idx) => <EventView key={idx} event={{ at: Date.now(), payload: e }} />)}
    </div>
  );
}

function RequestReply({ workspace, channel }) {
  const [body, setBody] = useState('{\n  "question": "ping"\n}');
  const [answer, setAnswer] = useState(null);
  const [error, setError] = useState(null);
  const [sending, setSending] = useState(false);
  const send = () => {
    setSending(true);
    setError(null);
    const started = Date.now();
    request('POST', backend.urls.proxy(workspace.id, `/channels/${encodeURIComponent(channel.name)}/request`), body, { contentType: 'application/json', raw: true })
      .then(async (res) => setAnswer({ status: res.status, took: Date.now() - started, correlation: res.headers.get('X-Correlation-Id'), body: await res.text() }))
      .catch(setError)
      .finally(() => setSending(false));
  };
  return (
    <div className="card">
      <div className="card-title">
        <h2>Request reply</h2>
        <button className="btn sm primary" onClick={send} disabled={sending}>
          <Icon name="send" />
          {sending ? 'Waiting for the reply…' : 'Send'}
        </button>
      </div>
      <Field label="Request">
        <TextArea className="mono" rows={6} value={body} onChange={setBody} />
      </Field>
      <ErrorAlert error={error} />
      {answer && (
        <div>
          <div className="row" style={{ gap: 6 }}>
            <Badge kind={answer.status < 400 ? 'positive' : 'negative'}>{answer.status}</Badge>
            <span className="faint small">{answer.took} ms</span>
            {answer.correlation && <span className="faint small mono">{answer.correlation}</span>}
          </div>
          <pre className="mono small" style={{ marginTop: 8, whiteSpace: 'pre-wrap' }}>
            {answer.body}
          </pre>
        </div>
      )}
    </div>
  );
}

export function ConsolePage() {
  const { workspace } = useWorkspace();
  const can = useCan();
  const [query, setQuery] = useQueryState();
  const list = useAsync(() => backend.run('channels.list', workspace.id), [workspace.id]);
  const channels = (list.data || []).filter((c) => c.enabled);
  const channel = channels.find((c) => c.name === query.channel) || channels[0];
  const writes = can('console:write');
  return (
    <div className="content">
      <PageHeader title="Console" description="Try the channels as their callers will: what is published goes to the broker, what is read is served by the events gateway of the workspace.">
        {channels.length > 0 && (
          <Select value={channel ? channel.name : ''} onChange={(v) => setQuery({ channel: v })} options={channels.map((c) => ({ value: c.name, label: c.name }))} />
        )}
      </PageHeader>
      <ErrorAlert error={list.error} />
      {list.loading && !list.data && <Loading />}
      {list.data && !channel && (
        <div className="card">
          <Empty title="No channel to try">Open a channel first.</Empty>
        </div>
      )}
      {channel && (
        <>
          <div className="row mb" style={{ gap: 6 }}>
            {channel.operations.map((o) => (
              <Badge key={o} kind="accent">
                {o}
              </Badge>
            ))}
            <span className="faint small mono">{channel.endpoints.events}</span>
          </div>
          <div className="grid cols-2">
            <div className="stack">
              {channel.operations.includes('publish') && writes && <Publish workspace={workspace} channel={channel} />}
              {channel.operations.includes('request') && writes && <RequestReply workspace={workspace} channel={channel} />}
              <Peek workspace={workspace} channel={channel} />
            </div>
            {channel.operations.includes('subscribe') && <Tail workspace={workspace} channel={channel} />}
          </div>
        </>
      )}
    </div>
  );
}
