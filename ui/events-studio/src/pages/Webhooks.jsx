import { useState } from 'react';
import { useCan, useWorkspace } from '../App';
import { Badge, Empty, ErrorAlert, Field, LinesInput, Loading, Modal, NumberInput, PageHeader, SecretInput, Select, TextInput, Toggle, useAsync, useConfirm, useToast } from '../components/ui';
import { backend } from '../lib/backend';
import { fmtDate, fmtInt } from '../lib/format';

const MODES = [
  { value: 'structured', label: 'structured: the CloudEvent as json' },
  { value: 'binary', label: 'binary: the data as the body, the attributes in ce- headers' },
  { value: 'raw', label: 'raw: the data alone' },
];

const headersOf = (lines) =>
  Object.fromEntries(
    (lines || [])
      .map((l) => {
        const idx = l.indexOf(':');
        return idx > 0 ? [l.substring(0, idx).trim(), l.substring(idx + 1).trim()] : null;
      })
      .filter(Boolean)
  );

function WebhookModal({ workspace, webhook, channels, onClose, onSaved }) {
  const toast = useToast();
  const creating = !webhook;
  const endpoint = (webhook && webhook.endpoint) || {};
  const retry = (webhook && webhook.retry) || {};
  const [name, setName] = useState(webhook ? webhook.name : '');
  const [channel, setChannel] = useState(webhook ? webhook.channel || '' : (channels[0] || {}).name || '');
  const [enabled, setEnabled] = useState(webhook ? webhook.enabled : true);
  const [url, setUrl] = useState(endpoint.url || '');
  const [method, setMethod] = useState(endpoint.method || 'POST');
  const [mode, setMode] = useState(endpoint.mode || 'structured');
  const [secret, setSecret] = useState(endpoint.secret || '');
  const [headers, setHeaders] = useState(Object.entries(endpoint.headers || {}).map(([k, v]) => `${k}: ${v}`));
  const [attempts, setAttempts] = useState(retry.max_attempts || 5);
  const [inFlight, setInFlight] = useState(webhook ? webhook.max_in_flight : 1);
  const [saving, setSaving] = useState(false);
  const save = () => {
    setSaving(true);
    const body = {
      name,
      channel,
      enabled,
      endpoint: { url, method, mode, secret: secret || null, headers: headersOf(headers) },
      retry: { max_attempts: attempts || 5 },
      max_in_flight: inFlight || 1,
    };
    (creating ? backend.run('webhooks.create', workspace.id, { body }) : backend.run('webhooks.update', workspace.id, { wid: webhook.id, body }))
      .then(() => {
        toast.success(creating ? 'Webhook created' : 'Webhook saved');
        onSaved();
      })
      .catch(toast.error)
      .finally(() => setSaving(false));
  };
  return (
    <Modal
      open
      size="wide"
      onClose={onClose}
      title={creating ? 'New webhook' : `Edit ${webhook.name}`}
      footer={
        <>
          <button className="btn" onClick={onClose}>
            Cancel
          </button>
          <button className="btn primary" disabled={!name.trim() || !channel || !url.trim() || saving} onClick={save}>
            {saving ? 'Saving…' : 'Save'}
          </button>
        </>
      }
    >
      <div className="form-grid">
        <Field label="Name">
          <TextInput value={name} onChange={setName} placeholder="orders to the crm" autoFocus />
        </Field>
        <Field label="Enabled">
          <Toggle value={enabled} onChange={setEnabled} />
        </Field>
      </div>
      <Field label="Channel" hint="The events it reads, the way the channel reads them (in a group of its own unless the channel names one)">
        <Select value={channel} onChange={setChannel} options={channels.map((c) => ({ value: c.name, label: c.name }))} placeholder="Pick a channel" />
      </Field>
      <div className="form-grid">
        <Field label="Url">
          <TextInput value={url} onChange={setUrl} placeholder="https://crm.example.com/hooks/orders" />
        </Field>
        <Field label="Method">
          <Select value={method} onChange={setMethod} options={['POST', 'PUT', 'PATCH'].map((m) => ({ value: m, label: m }))} />
        </Field>
      </div>
      <Field label="Mode">
        <Select value={mode} onChange={setMode} options={MODES} />
      </Field>
      <Field label="Signing secret" hint="Signs each delivery (HMAC-SHA256), so the endpoint knows it comes from here">
        <SecretInput value={secret} onChange={setSecret} />
      </Field>
      <Field label="Headers" hint="One 'Name: value' per line">
        <LinesInput value={headers} onChange={setHeaders} rows={2} placeholder="Authorization: Bearer ..." />
      </Field>
      <div className="form-grid">
        <Field label="Attempts" hint="Before it gives an event up">
          <NumberInput value={attempts} onChange={setAttempts} />
        </Field>
        <Field label="Deliveries at once" hint="1 keeps the order of the events">
          <NumberInput value={inFlight} onChange={setInFlight} />
        </Field>
      </div>
    </Modal>
  );
}

function StatusModal({ workspace, webhook, onClose }) {
  const status = useAsync(() => backend.run('webhooks.status', workspace.id, { wid: webhook.id }), [webhook.id]);
  const s = status.data || {};
  return (
    <Modal open onClose={onClose} title={`Deliveries · ${webhook.name}`}>
      <ErrorAlert error={status.error} />
      {status.loading && <Loading />}
      {status.data && (
        <>
          {s.reason && <div className="alert info mb">{s.reason}</div>}
          <table className="table">
            <tbody>
              {Object.entries(s)
                .filter(([, v]) => typeof v !== 'object' || v === null)
                .map(([k, v]) => (
                  <tr key={k}>
                    <td className="muted">{k.replace(/_/g, ' ')}</td>
                    <td>{typeof v === 'number' && k.endsWith('_at') ? fmtDate(v) : typeof v === 'number' ? fmtInt(v) : String(v)}</td>
                  </tr>
                ))}
            </tbody>
          </table>
          <pre className="mono small" style={{ marginTop: 10, whiteSpace: 'pre-wrap' }}>
            {JSON.stringify(s, null, 2)}
          </pre>
        </>
      )}
    </Modal>
  );
}

export function WebhooksPage() {
  const { workspace } = useWorkspace();
  const can = useCan();
  const toast = useToast();
  const confirm = useConfirm();
  const list = useAsync(() => backend.run('webhooks.list', workspace.id), [workspace.id]);
  const channels = useAsync(() => backend.run('channels.list', workspace.id), [workspace.id]);
  const [editing, setEditing] = useState(null);
  const [status, setStatus] = useState(null);
  const webhooks = list.data || [];
  const subscribable = (channels.data || []).filter((c) => c.enabled && c.operations.includes('subscribe'));
  const remove = async (w) => {
    if (!(await confirm({ title: `Delete ${w.name}?`, message: 'Its deliveries stop.', danger: true, confirmLabel: 'Delete' }))) return;
    backend
      .run('webhooks.delete', workspace.id, { wid: w.id })
      .then(() => {
        toast.success('Webhook deleted');
        list.reload();
      })
      .catch(toast.error);
  };
  return (
    <div className="content">
      <PageHeader title="Webhooks" description="The events of a channel pushed to an http endpoint: signed, retried, delivered by one node at a time.">
        {can('config:write') && (
          <button className="btn primary" disabled={subscribable.length === 0} title={subscribable.length === 0 ? 'Open a channel others may subscribe to first' : ''} onClick={() => setEditing('new')}>
            New webhook
          </button>
        )}
      </PageHeader>
      <ErrorAlert error={list.error} />
      {list.loading && !list.data && <Loading />}
      {list.data && webhooks.length === 0 && (
        <div className="card">
          <Empty title="No webhook yet">Push the events of a channel to a service that cannot subscribe itself.</Empty>
        </div>
      )}
      {webhooks.length > 0 && (
        <div className="card flush">
          <div className="table-wrap">
            <table className="table">
              <thead>
                <tr>
                  <th>Name</th>
                  <th>Channel</th>
                  <th>Endpoint</th>
                  <th>Mode</th>
                  <th>State</th>
                  <th />
                </tr>
              </thead>
              <tbody>
                {webhooks.map((w) => (
                  <tr key={w.id}>
                    <td>{w.name}</td>
                    <td className="mono">{w.channel || '—'}</td>
                    <td className="mono small truncate" style={{ maxWidth: 280 }}>
                      {w.endpoint.method} {w.endpoint.url}
                    </td>
                    <td>{w.endpoint.mode}</td>
                    <td>{w.enabled ? <Badge kind="positive">enabled</Badge> : <Badge>disabled</Badge>}</td>
                    <td>
                      <div className="row" style={{ gap: 6, justifyContent: 'flex-end' }}>
                        {can('activity:read') && (
                          <button className="btn sm" onClick={() => setStatus(w)}>
                            Deliveries
                          </button>
                        )}
                        {can('config:write') && (
                          <>
                            <button className="btn sm" onClick={() => setEditing(w)}>
                              Edit
                            </button>
                            <button className="btn sm danger" onClick={() => remove(w)}>
                              Delete
                            </button>
                          </>
                        )}
                      </div>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}
      {editing && (
        <WebhookModal
          workspace={workspace}
          webhook={editing === 'new' ? null : editing}
          channels={subscribable}
          onClose={() => setEditing(null)}
          onSaved={() => {
            setEditing(null);
            list.reload();
          }}
        />
      )}
      {status && <StatusModal workspace={workspace} webhook={status} onClose={() => setStatus(null)} />}
    </div>
  );
}
