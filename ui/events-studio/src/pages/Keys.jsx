import { useState } from 'react';
import { useCan, useWorkspace } from '../App';
import { Badge, CopyButton, Empty, ErrorAlert, Field, Loading, Modal, NumberInput, PageHeader, Readonly, Segmented, TextInput, Toggle, useAsync, useConfirm, useToast } from '../components/ui';
import { backend } from '../lib/backend';
import { fmtDay } from '../lib/format';

const OPS = ['publish', 'subscribe', 'request'];

/** the scopes of a key as a grid: one row per channel, one column per operation */
function ScopesEditor({ channels, value, onChange }) {
  const has = (channel, op) => value.includes(`${channel}:${op}`) || value.includes(`${channel}:*`) || value.includes(channel);
  const toggle = (channel, op) => {
    const expanded = value.flatMap((s) => (s === channel || s === `${channel}:*` ? OPS.map((o) => `${channel}:${o}`) : [s]));
    const scope = `${channel}:${op}`;
    onChange(expanded.includes(scope) ? expanded.filter((s) => s !== scope) : [...expanded, scope]);
  };
  return (
    <table className="table">
      <thead>
        <tr>
          <th>Channel</th>
          {OPS.map((o) => (
            <th key={o}>{o}</th>
          ))}
        </tr>
      </thead>
      <tbody>
        {channels.map((c) => (
          <tr key={c.name}>
            <td className="mono">{c.name}</td>
            {OPS.map((o) => (
              <td key={o}>
                {c.operations.includes(o) ? <input type="checkbox" checked={has(c.name, o)} onChange={() => toggle(c.name, o)} /> : <span className="faint">—</span>}
              </td>
            ))}
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function KeyModal({ workspace, apikey, channels, onClose, onSaved }) {
  const toast = useToast();
  const creating = !apikey;
  const [name, setName] = useState(apikey ? apikey.name : '');
  const [description, setDescription] = useState(apikey ? apikey.description : '');
  const [enabled, setEnabled] = useState(apikey ? apikey.enabled : true);
  const [everything, setEverything] = useState(apikey ? apikey.scopes === null : true);
  const [scopes, setScopes] = useState((apikey && apikey.scopes) || []);
  const [validUntil, setValidUntil] = useState(apikey && apikey.valid_until ? apikey.valid_until.substring(0, 10) : '');
  const [quotas, setQuotas] = useState(apikey ? apikey.quotas : null);
  const [saving, setSaving] = useState(false);
  const save = () => {
    setSaving(true);
    const body = { name, description, enabled, scopes: everything ? null : scopes, valid_until: validUntil || null, ...(quotas ? { quotas } : {}) };
    (creating ? backend.run('keys.create', workspace.id, { body }) : backend.run('keys.update', workspace.id, { kid: apikey.client_id, body }))
      .then((saved) => onSaved(saved, creating))
      .catch(toast.error)
      .finally(() => setSaving(false));
  };
  return (
    <Modal
      open
      size="wide"
      onClose={onClose}
      title={creating ? 'New API key' : `Edit ${apikey.name}`}
      footer={
        <>
          <button className="btn" onClick={onClose}>
            Cancel
          </button>
          <button className="btn primary" disabled={!name.trim() || saving} onClick={save}>
            {saving ? 'Saving…' : creating ? 'Create' : 'Save'}
          </button>
        </>
      }
    >
      <div className="form-grid">
        <Field label="Name">
          <TextInput value={name} onChange={setName} placeholder="billing service" autoFocus />
        </Field>
        <Field label="Enabled">
          <Toggle value={enabled} onChange={setEnabled} />
        </Field>
      </div>
      <Field label="Description">
        <TextInput value={description} onChange={setDescription} />
      </Field>
      <Field label="What the key may do">
        <Segmented
          value={everything ? 'all' : 'some'}
          onChange={(v) => setEverything(v === 'all')}
          options={[
            { value: 'all', label: 'Every channel' },
            { value: 'some', label: 'Some channels and operations' },
          ]}
        />
      </Field>
      {!everything && (channels.length === 0 ? <p className="muted small">No channel yet: the key may do nothing.</p> : <ScopesEditor channels={channels} value={scopes} onChange={setScopes} />)}
      <div className="form-grid" style={{ marginTop: 14 }}>
        <Field label="Valid until" hint="Empty: never expires">
          <input type="date" className="input" value={validUntil} onChange={(e) => setValidUntil(e.target.value)} />
        </Field>
      </div>
      <div className="form-grid">
        <Field label="Calls per second">
          <NumberInput value={quotas ? quotas.throttling_quota : null} onChange={(v) => setQuotas({ ...(quotas || {}), throttling_quota: v })} placeholder="workspace default" />
        </Field>
        <Field label="Calls per day">
          <NumberInput value={quotas ? quotas.daily_quota : null} onChange={(v) => setQuotas({ ...(quotas || {}), daily_quota: v })} placeholder="workspace default" />
        </Field>
        <Field label="Calls per month">
          <NumberInput value={quotas ? quotas.monthly_quota : null} onChange={(v) => setQuotas({ ...(quotas || {}), monthly_quota: v })} placeholder="workspace default" />
        </Field>
      </div>
    </Modal>
  );
}

function SecretModal({ apikey, onClose }) {
  return (
    <Modal open onClose={onClose} title={`The secret of ${apikey.name}`} footer={<button className="btn primary" onClick={onClose}>Done</button>}>
      <div className="alert warning mb">Copy it now: the studio does not show it again unless you reset it.</div>
      <Field label="Client id">
        <Readonly value={apikey.client_id} />
      </Field>
      <Field label="Client secret">
        <Readonly value={apikey.client_secret} />
      </Field>
      <Field label="Basic authorization">
        <Readonly value={`Basic ${btoa(`${apikey.client_id}:${apikey.client_secret}`)}`} />
      </Field>
    </Modal>
  );
}

export function KeysPage() {
  const { workspace } = useWorkspace();
  const can = useCan();
  const toast = useToast();
  const confirm = useConfirm();
  const list = useAsync(() => backend.run('keys.list', workspace.id), [workspace.id]);
  const channels = useAsync(() => backend.run('channels.list', workspace.id), [workspace.id]);
  const [editing, setEditing] = useState(null);
  const [secret, setSecret] = useState(null);
  const keys = list.data || [];
  const manage = can('keys:manage');
  const reset = async (k) => {
    if (!(await confirm({ title: `Reset the secret of ${k.name}?`, message: 'The current secret stops working right away.', danger: true, confirmLabel: 'Reset' }))) return;
    backend
      .run('keys.resetSecret', workspace.id, { kid: k.client_id })
      .then((saved) => {
        setSecret(saved);
        list.reload();
      })
      .catch(toast.error);
  };
  const remove = async (k) => {
    if (!(await confirm({ title: `Delete ${k.name}?`, message: 'Its calls are refused from now on.', danger: true, confirmLabel: 'Delete' }))) return;
    backend
      .run('keys.delete', workspace.id, { kid: k.client_id })
      .then(() => {
        toast.success('API key deleted');
        list.reload();
      })
      .catch(toast.error);
  };
  return (
    <div className="content">
      <PageHeader title="API Keys" description="Who may call this event API, on which channels, for what, and how much.">
        {manage && (
          <button className="btn primary" onClick={() => setEditing('new')}>
            New API key
          </button>
        )}
      </PageHeader>
      {!workspace.settings.keys_required && <div className="alert warning mb">This workspace does not require a key: anyone reaching it may use every channel. See the settings.</div>}
      <ErrorAlert error={list.error} />
      {list.loading && !list.data && <Loading />}
      {list.data && keys.length === 0 && (
        <div className="card">
          <Empty title="No API key yet">A caller authenticates with the client id and the secret of a key (basic authorization, or the Otoroshi-Client-Id / Otoroshi-Client-Secret headers).</Empty>
        </div>
      )}
      {keys.length > 0 && (
        <div className="card flush">
          <div className="table-wrap">
            <table className="table">
              <thead>
                <tr>
                  <th>Name</th>
                  <th>Client id</th>
                  <th>May</th>
                  <th>Expires</th>
                  <th>State</th>
                  <th />
                </tr>
              </thead>
              <tbody>
                {keys.map((k) => (
                  <tr key={k.client_id}>
                    <td>
                      <div>{k.name}</div>
                      <div className="faint small">{k.description}</div>
                    </td>
                    <td className="mono small">
                      {k.client_id} <CopyButton text={k.client_id} />
                    </td>
                    <td className="small">
                      {k.scopes === null ? (
                        <Badge kind="accent">everything</Badge>
                      ) : k.scopes.length === 0 ? (
                        <Badge kind="warning">nothing</Badge>
                      ) : (
                        <div className="row" style={{ gap: 4, flexWrap: 'wrap' }}>
                          {k.scopes.map((s) => (
                            <span key={s} className="chip mono">
                              {s}
                            </span>
                          ))}
                        </div>
                      )}
                    </td>
                    <td className="small">{k.valid_until ? fmtDay(k.valid_until) : <span className="faint">never</span>}</td>
                    <td>{k.expired ? <Badge kind="negative">expired</Badge> : k.enabled ? <Badge kind="positive">enabled</Badge> : <Badge>disabled</Badge>}</td>
                    <td>
                      {manage && (
                        <div className="row" style={{ gap: 6, justifyContent: 'flex-end' }}>
                          <button className="btn sm" onClick={() => setEditing(k)}>
                            Edit
                          </button>
                          <button className="btn sm" onClick={() => reset(k)}>
                            Reset secret
                          </button>
                          <button className="btn sm danger" onClick={() => remove(k)}>
                            Delete
                          </button>
                        </div>
                      )}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}
      {editing && (
        <KeyModal
          workspace={workspace}
          apikey={editing === 'new' ? null : editing}
          channels={(channels.data || []).filter((c) => c.enabled)}
          onClose={() => setEditing(null)}
          onSaved={(saved, created) => {
            setEditing(null);
            list.reload();
            if (created) setSecret(saved);
            else toast.success('API key saved');
          }}
        />
      )}
      {secret && <SecretModal apikey={secret} onClose={() => setSecret(null)} />}
    </div>
  );
}
