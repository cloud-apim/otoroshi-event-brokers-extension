import { useState } from 'react';
import { useCan, useWorkspace } from '../App';
import { Badge, Empty, ErrorAlert, Field, JsonInput, LinesInput, Loading, Modal, NumberInput, PageHeader, SecretInput, Select, TextInput, useAsync, useConfirm, useToast } from '../components/ui';
import { backend } from '../lib/backend';
import { BROKERS, brokerLabel, brokerOf, getAt, setAt, STATE_KINDS } from '../lib/brokers';
import { fmtDate, fmtInt } from '../lib/format';
import { bootstrap } from '../lib/bootstrap';

function SettingField({ field, settings, onChange }) {
  const value = getAt(settings, field.key);
  const set = (v) => onChange(setAt(settings, field.key, v));
  switch (field.type) {
    case 'lines':
      return <LinesInput value={value || []} onChange={set} rows={2} placeholder={field.placeholder} />;
    case 'select':
      return (
        <Select
          value={value === undefined || value === null ? '' : String(value)}
          onChange={(v) => set(field.number ? Number(v) : v)}
          options={field.options.map((o) => ({ value: o, label: o }))}
          placeholder=""
        />
      );
    case 'number':
      return <NumberInput value={value} onChange={(v) => set(v === null ? undefined : v)} placeholder={field.placeholder} />;
    case 'secret':
      return <SecretInput value={value || ''} onChange={set} />;
    default:
      return <TextInput value={value || ''} onChange={set} placeholder={field.placeholder} />;
  }
}

function ConnectionModal({ workspace, connection, onClose, onSaved }) {
  const toast = useToast();
  const creating = !connection;
  const [name, setName] = useState(connection ? connection.name : '');
  const [description, setDescription] = useState(connection ? connection.description : '');
  const [broker, setBroker] = useState(connection ? connection.broker : 'kafka');
  const [settings, setSettings] = useState(connection ? connection.settings || {} : null);
  const [advanced, setAdvanced] = useState(false);
  const [saving, setSaving] = useState(false);
  // a new connection starts from the template of its broker, never from an object of the studio's own
  const template = useAsync(
    () => (creating ? backend.run('connections.template', workspace.id, { query: { broker } }).then((t) => setSettings(t)) : Promise.resolve(null)),
    [broker]
  );
  const spec = brokerOf(broker);
  const save = () => {
    setSaving(true);
    const body = { name, description, broker, settings };
    (creating ? backend.run('connections.create', workspace.id, { body }) : backend.run('connections.update', workspace.id, { cid: connection.id, body }))
      .then(() => {
        toast.success(creating ? 'Broker connected' : 'Broker saved');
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
      title={creating ? 'Connect a broker' : `Edit ${connection.name}`}
      footer={
        <>
          {!creating && (
            <a className="btn" href={`${bootstrap.adminUrl}/extensions/cloud-apim/event-brokers/connections/edit/${connection.id}`} target="_blank" rel="noreferrer">
              Full form
            </a>
          )}
          <span className="grow" />
          <button className="btn" onClick={onClose}>
            Cancel
          </button>
          <button className="btn primary" disabled={!name.trim() || !settings || saving} onClick={save}>
            {saving ? 'Saving…' : 'Save'}
          </button>
        </>
      }
    >
      <div className="form-grid">
        <Field label="Name">
          <TextInput value={name} onChange={setName} placeholder="Main kafka" autoFocus />
        </Field>
        <Field label="Broker">
          <Select value={broker} onChange={setBroker} disabled={!creating} options={BROKERS.map((b) => ({ value: b.id, label: b.label }))} />
        </Field>
      </div>
      <Field label="Description">
        <TextInput value={description} onChange={setDescription} />
      </Field>
      {template.loading && creating && <Loading />}
      {settings && !advanced && (
        <div className="form-grid">
          {spec.fields.map((f) => (
            <Field key={f.key} label={f.label}>
              <SettingField field={f} settings={settings} onChange={setSettings} />
            </Field>
          ))}
        </div>
      )}
      {settings && advanced && (
        <Field label="Settings" hint="Every setting of the connection, as the extension stores it (TLS, authentication, tuning). Vault references (${vault://...}) are kept as they are.">
          <JsonInput key={broker} value={settings} onChange={setSettings} rows={16} />
        </Field>
      )}
      <button className="btn sm ghost" onClick={() => setAdvanced(!advanced)}>
        {advanced ? 'Back to the main settings' : 'Every setting (json)'}
      </button>
    </Modal>
  );
}

function LagModal({ workspace, connection, onClose }) {
  const [group, setGroup] = useState('');
  const [topic, setTopic] = useState('');
  const [result, setResult] = useState(null);
  const [error, setError] = useState(null);
  const check = () => {
    setError(null);
    backend
      .run('connections.lag', workspace.id, { cid: connection.id, query: { group, topic } })
      .then(setResult)
      .catch(setError);
  };
  return (
    <Modal open onClose={onClose} title={`How far behind a group is · ${connection.name}`} footer={<button className="btn primary" disabled={!group.trim()} onClick={check}>Check</button>}>
      <p className="muted small mb">Where the broker tells it: Kafka (committed offsets against the end of each partition) and Redis streams.</p>
      <div className="form-grid">
        <Field label="Group">
          <TextInput value={group} onChange={setGroup} placeholder="billing" />
        </Field>
        <Field label="Topic or stream">
          <TextInput value={topic} onChange={setTopic} placeholder="orders" />
        </Field>
      </div>
      <ErrorAlert error={error} />
      {result && (
        <div className="card tight">
          <div className="kpi">
            <div className="label">Lag</div>
            <div className="value">{fmtInt(result.lag)}</div>
          </div>
          <pre className="mono small" style={{ marginTop: 10, whiteSpace: 'pre-wrap' }}>
            {JSON.stringify(result, null, 2)}
          </pre>
        </div>
      )}
    </Modal>
  );
}

export function BrokersPage() {
  const { workspace } = useWorkspace();
  const can = useCan();
  const toast = useToast();
  const confirm = useConfirm();
  const list = useAsync(() => backend.run('connections.list', workspace.id), [workspace.id]);
  const [editing, setEditing] = useState(null);
  const [lag, setLag] = useState(null);
  const connections = list.data || [];
  const remove = async (c) => {
    if (!(await confirm({ title: `Delete ${c.name}?`, message: 'The connection is closed on every node. A channel or a webhook using it must go first.', danger: true, confirmLabel: 'Delete' }))) return;
    backend
      .run('connections.delete', workspace.id, { cid: c.id })
      .then(() => {
        toast.success('Broker deleted');
        list.reload();
      })
      .catch(toast.error);
  };
  return (
    <div className="content">
      <PageHeader title="Brokers" description="The connections the channels of this workspace read and write. Owned by the workspace, or shared by the gateway (read only here).">
        {can('config:write') && (
          <button className="btn primary" onClick={() => setEditing('new')}>
            Connect a broker
          </button>
        )}
      </PageHeader>
      <ErrorAlert error={list.error} />
      {list.loading && !list.data && <Loading />}
      {list.data && connections.length === 0 && (
        <div className="card">
          <Empty title="No broker yet">Connect a broker, or name a shared one from a channel.</Empty>
        </div>
      )}
      <div className="grid cols-2">
        {connections.map((c) => {
          const status = c.status || {};
          const traffic = status.traffic || {};
          return (
            <div key={c.id} className="card">
              <div className="row between">
                <div className="truncate">
                  <h3 className="truncate">{c.name}</h3>
                  <div className="faint small mono truncate">{c.id}</div>
                </div>
                <div className="row" style={{ gap: 6 }}>
                  <Badge kind="info">{brokerLabel(c.broker)}</Badge>
                  {!c.owned && <Badge title="Owned by the gateway: changed where it is owned">shared</Badge>}
                  <Badge kind={STATE_KINDS[status.state || 'unknown']} dot>
                    {status.state || 'unknown'}
                  </Badge>
                </div>
              </div>
              {c.description && (
                <p className="muted small" style={{ marginTop: 6 }}>
                  {c.description}
                </p>
              )}
              {status.error && <div className="alert error small" style={{ marginTop: 8 }}>{status.error}</div>}
              <div className="kv small" style={{ marginTop: 10 }}>
                <span className="muted">Published</span> <span>{fmtInt(traffic.published)}</span>
                <span className="muted">Consumed</span> <span>{fmtInt(traffic.consumed)}</span>
                <span className="muted">Open subscriptions</span> <span>{fmtInt(traffic.subscriptions)}</span>
                {status.since && (
                  <>
                    <span className="muted">Since</span> <span>{fmtDate(status.since)}</span>
                  </>
                )}
                <span className="muted">Used by</span> <span>{c.used_by.length ? c.used_by.join(', ') : 'no channel'}</span>
              </div>
              <div className="row" style={{ marginTop: 12 }}>
                {(c.broker === 'kafka' || c.broker === 'redis') && can('activity:read') && (
                  <button className="btn sm" onClick={() => setLag(c)}>
                    Lag of a group
                  </button>
                )}
                <span className="grow" />
                {c.owned && can('config:write') && (
                  <>
                    <button className="btn sm" onClick={() => setEditing(c)}>
                      Edit
                    </button>
                    <button className="btn sm danger" onClick={() => remove(c)}>
                      Delete
                    </button>
                  </>
                )}
              </div>
            </div>
          );
        })}
      </div>
      {editing && (
        <ConnectionModal
          workspace={workspace}
          connection={editing === 'new' ? null : editing}
          onClose={() => setEditing(null)}
          onSaved={() => {
            setEditing(null);
            list.reload();
          }}
        />
      )}
      {lag && <LagModal workspace={workspace} connection={lag} onClose={() => setLag(null)} />}
    </div>
  );
}
