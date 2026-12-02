import { useState } from 'react';
import { useCan, useWorkspace } from '../App';
import { Badge, copyToClipboard, CopyButton, Empty, ErrorAlert, Field, Loading, Modal, NumberInput, PageHeader, Readonly, Segmented, TextInput, Toggle, useAsync, useConfirm, useToast } from '../components/ui';
import { Icon } from '../components/icons';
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

const masked = (apikey) => `${apikey.bearer_prefix}••••••••••••••••••••••••`;

/**
 * The bearer of a key: masked, revealed on demand, copied, or replaced by a new one. `fresh` is a key that just
 * got its bearer (created, or reset): it is shown at once. Otherwise reading it is a reveal, which is audited.
 */
function BearerModal({ workspace, apikey, fresh, onClose, onReset }) {
  const toast = useToast();
  const confirm = useConfirm();
  const [current, setCurrent] = useState(fresh || null);
  const [full, setFull] = useState(!!fresh);
  const [loading, setLoading] = useState(false);
  const [resetting, setResetting] = useState(false);
  const bearer = current && current.bearer;
  const reveal = () => {
    if (bearer) return setFull(!full);
    setLoading(true);
    backend
      .run('keys.reveal', workspace.id, { kid: apikey.client_id })
      .then((k) => {
        setCurrent(k);
        setFull(true);
      })
      .catch(toast.error)
      .finally(() => setLoading(false));
  };
  const reset = async () => {
    if (!(await confirm({ title: `Reset the bearer of ${apikey.name}?`, message: 'The key gets a new secret: callers still using the current bearer are refused within a few seconds.', danger: true, confirmLabel: 'Reset' })))
      return;
    setResetting(true);
    backend
      .run('keys.resetSecret', workspace.id, { kid: apikey.client_id })
      .then((k) => {
        setCurrent(k);
        setFull(true);
        toast.success('New bearer: copy it');
        if (onReset) onReset();
      })
      .catch(toast.error)
      .finally(() => setResetting(false));
  };
  return (
    <Modal
      open
      onClose={onClose}
      title={`API key ${apikey.name}`}
      footer={
        <>
          <button className="btn danger left" disabled={resetting} onClick={reset} title="Replace the secret of this key">
            <Icon name="refresh" />
            {resetting ? 'Resetting…' : 'Reset'}
          </button>
          <button className="btn primary" onClick={onClose}>
            Done
          </button>
        </>
      }
    >
      <p className="muted">
        {fresh ? 'This is the bearer of the key: give it to the caller, and keep it secret.' : 'Callers send it as a bearer token. Keep it secret.'}
      </p>
      <div className="secret mono">{full && bearer ? bearer : masked(apikey)}</div>
      <div className="row">
        {bearer ? (
          <CopyButton text={bearer} className="btn sm" label="Copy" />
        ) : (
          <button className="btn sm" disabled={loading} onClick={() => backend.run('keys.reveal', workspace.id, { kid: apikey.client_id }).then((k) => { setCurrent(k); copyToClipboard(k.bearer); toast.success('Copied'); }).catch(toast.error)}>
            <Icon name="copy" />
            Copy
          </button>
        )}
        <button className="btn sm ghost" disabled={loading} onClick={reveal}>
          <Icon name={full && bearer ? 'eyeOff' : 'eye'} />
          {loading ? 'Revealing…' : full && bearer ? 'Hide' : 'Reveal'}
        </button>
      </div>
      <Field label="How to call">
        <Readonly value={`Authorization: Bearer ${full && bearer ? bearer : masked(apikey)}`} copy={false} />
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
  // the key whose bearer is shown, and whether it just got it
  const [shown, setShown] = useState(null);
  const keys = list.data || [];
  const manage = can('keys:manage');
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
          <Empty title="No API key yet">A caller sends the bearer of a key: Authorization: Bearer otoapk_….</Empty>
        </div>
      )}
      {keys.length > 0 && (
        <div className="card flush">
          <div className="table-wrap">
            <table className="table">
              <thead>
                <tr>
                  <th>Name</th>
                  <th>Key</th>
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
                    <td className="mono small truncate" style={{ maxWidth: 260 }}>
                      {masked(k)}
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
                          <button className="btn sm" onClick={() => setShown({ apikey: k })} title="Show, copy or reset the bearer">
                            <Icon name="key" />
                            Bearer
                          </button>
                          <button className="btn sm" onClick={() => setEditing(k)}>
                            Edit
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
            if (created) setShown({ apikey: saved, fresh: saved });
            else toast.success('API key saved');
          }}
        />
      )}
      {shown && <BearerModal workspace={workspace} apikey={shown.apikey} fresh={shown.fresh} onClose={() => setShown(null)} onReset={list.reload} />}
    </div>
  );
}
