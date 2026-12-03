import { useState } from 'react';
import { useCan, useWorkspace } from '../App';
import { Badge, CopyButton, Empty, ErrorAlert, Field, LinesInput, Loading, Modal, NumberInput, PageHeader, Pager, Segmented, Select, TextInput, Toggle, useAsync, useConfirm, usePaged, useToast } from '../components/ui';
import { Icon } from '../components/icons';
import { backend } from '../lib/backend';
import { bootstrap } from '../lib/bootstrap';
import { fmtDate, fmtDay, fmtInt, fmtRelative } from '../lib/format';
import { Link } from '../lib/router';

// The api keys of a workspace, laid out like the ones of AI Studio. A caller sends the bearer of a key; what the key
// may do is a list of scopes (`<channel>:<operation>`, see `Scopes` in the extension), none meaning everything.

const DAY = 24 * 3600 * 1000;
const OPS = ['publish', 'subscribe', 'request'];

const EXPIRIES = [
  { value: 'never', label: 'Never' },
  { value: '7', label: 'In 7 days' },
  { value: '30', label: 'In 30 days' },
  { value: '90', label: 'In 90 days' },
  { value: '365', label: 'In 1 year' },
  { value: 'date', label: 'On a date…' },
];

const SCOPE_MODES = [
  { value: 'all', label: 'All channels' },
  { value: 'selected', label: 'Selected channels' },
  { value: 'custom', label: 'Custom rules' },
];

const SCOPE = /^[A-Za-z0-9*][A-Za-z0-9._~*-]{0,127}(:(publish|subscribe|request|\*))?$/;

const pad = (n) => String(n).padStart(2, '0');

const validUntilOf = (apikey) => (apikey && apikey.valid_until ? Date.parse(apikey.valid_until) : null);

// the gateway refuses an expired key, and reads it as disabled
const isExpired = (apikey, now = Date.now()) => {
  const v = validUntilOf(apikey);
  return v !== null && v <= now;
};

// the local day of a date, as the value of a date input
function localDay(ts) {
  const d = new Date(ts);
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`;
}

// a key valid until a day works through the end of that day
function endOfDay(day) {
  const [y, m, d] = day.split('-').map(Number);
  return new Date(y, m - 1, d, 23, 59, 59, 999).getTime();
}

// the validUntil of the form: null for no expiration, undefined while no date is picked
function expiryOf(form, apikey) {
  if (form.expiry === 'never') return null;
  if (form.expiry !== 'date') return Date.now() + Number(form.expiry) * DAY;
  if (!form.expiryDate) return undefined;
  const current = validUntilOf(apikey);
  // an untouched date keeps its exact time
  return current !== null && localDay(current) === form.expiryDate ? current : endOfDay(form.expiryDate);
}

// how the scopes of a key read in the form: none is every channel, exact `<channel>:<operation>` of the channels a
// selection, anything else (globs, a channel alone, `*`) rules
function scopeModeOf(scopes, channels) {
  if (scopes === null || scopes === undefined) return 'all';
  const exact = scopes.every((s) => {
    const [channel, op] = s.split(':');
    return op && OPS.includes(op) && channels.some((c) => c.name === channel);
  });
  return exact ? 'selected' : 'custom';
}

function Expiry({ apikey }) {
  const v = validUntilOf(apikey);
  if (v === null) return <span className="muted">never</span>;
  if (isExpired(apikey)) {
    return (
      <Badge kind="negative" title={`Expired on ${fmtDate(v)}`}>
        Expired
      </Badge>
    );
  }
  if (v - Date.now() < 7 * DAY) {
    return (
      <Badge kind="warning" title={fmtDate(v)}>
        {fmtRelative(v)}
      </Badge>
    );
  }
  return <span title={fmtDate(v)}>{fmtDay(v)}</span>;
}

// what a key may do, as a short label for the list
function ScopesBadge({ apikey }) {
  const scopes = apikey.scopes;
  if (scopes === null || scopes === undefined) return null;
  if (scopes.length === 0) return <Badge kind="warning">no channel</Badge>;
  const channels = new Set(scopes.map((s) => s.split(':')[0]));
  return (
    <Badge kind="info" title={scopes.join('\n')}>
      {[...channels].some((c) => c.includes('*')) ? 'channel rules' : `${channels.size} channel${channels.size === 1 ? '' : 's'}`}
    </Badge>
  );
}

/** the operations of each channel the key may do: one row per channel, one column per operation */
function ScopesChecklist({ channels, value, onChange }) {
  const toggle = (scope, checked) => onChange(checked ? [...value, scope] : value.filter((v) => v !== scope));
  if (channels.length === 0) return <div className="muted small">The workspace has no channel yet.</div>;
  return (
    <div className="table-wrap">
      <table className="table compact">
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
              {OPS.map((o) => {
                const scope = `${c.name}:${o}`;
                return (
                  <td key={o}>
                    {c.operations.includes(o) ? (
                      <input type="checkbox" checked={value.includes(scope)} onChange={(e) => toggle(scope, e.target.checked)} />
                    ) : (
                      <span className="faint" title={`The channel does not offer ${o}`}>
                        —
                      </span>
                    )}
                  </td>
                );
              })}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function KeyModal({ workspace, apikey, channels, onClose, onSaved }) {
  const toast = useToast();
  const c = bootstrap.config;
  const [form, setForm] = useState(() => {
    const mode = scopeModeOf(apikey ? apikey.scopes : null, channels);
    return {
      name: apikey ? apikey.name : '',
      enabled: apikey ? apikey.enabled : true,
      expiry: validUntilOf(apikey) !== null ? 'date' : 'never',
      expiryDate: validUntilOf(apikey) !== null ? localDay(validUntilOf(apikey)) : '',
      scopeMode: mode,
      selected: mode === 'selected' ? apikey.scopes : [],
      rules: mode === 'custom' ? apikey.scopes : [],
      override: apikey ? !apikey.uses_workspace_quotas : false,
      throttlingQuota: apikey ? apikey.quotas.throttling_quota : c.default_throttling_quota,
      dailyQuota: apikey ? apikey.quotas.daily_quota : c.default_daily_quota,
      monthlyQuota: apikey ? apikey.quotas.monthly_quota : c.default_monthly_quota,
    };
  });
  const [saving, setSaving] = useState(false);
  const set = (patch) => setForm((f) => ({ ...f, ...patch }));
  const validUntil = expiryOf(form, apikey);
  const wasExpired = !!apikey && isExpired(apikey);
  // an expired key can be saved as is, but a new date must be in the future
  const staysExpired = wasExpired && validUntil === validUntilOf(apikey);
  const pastDate = validUntil !== null && validUntil !== undefined && validUntil <= Date.now() && !staysExpired;
  const invalidExpiry = validUntil === undefined || pastDate;
  const scopes = form.scopeMode === 'all' ? null : form.scopeMode === 'selected' ? form.selected : form.rules;
  const ruleError = form.scopeMode === 'custom' ? form.rules.find((r) => !SCOPE.test(r)) : null;
  const invalidScopes = (form.scopeMode === 'selected' && form.selected.length === 0) || !!ruleError;
  // an expired key reads as disabled: giving it a new date enables it again
  const setExpiry = (patch) =>
    setForm((f) => {
      const next = { ...f, ...patch };
      const v = expiryOf(next, apikey);
      return wasExpired && (v === null || (v !== undefined && v > Date.now())) ? { ...next, enabled: true } : next;
    });

  const save = async () => {
    setSaving(true);
    try {
      const body = {
        name: form.name,
        enabled: form.enabled !== false,
        valid_until: validUntil,
        scopes,
        quotas: form.override ? { throttling_quota: Number(form.throttlingQuota), daily_quota: Number(form.dailyQuota), monthly_quota: Number(form.monthlyQuota) } : null,
      };
      const saved = apikey ? await backend.run('keys.update', workspace.id, { kid: apikey.client_id, body }) : await backend.run('keys.create', workspace.id, { body });
      toast.success(apikey ? 'API key saved' : 'API key created');
      onSaved(apikey ? null : saved);
    } catch (e) {
      toast.error(e);
    } finally {
      setSaving(false);
    }
  };

  return (
    <Modal
      open
      size="wide"
      onClose={onClose}
      title={apikey ? `Edit ${apikey.name}` : 'Create API Key'}
      footer={
        <>
          <button className="btn" onClick={onClose}>
            Cancel
          </button>
          <button className="btn primary" disabled={!form.name.trim() || invalidExpiry || invalidScopes || saving} onClick={save}>
            {saving ? 'Saving…' : apikey ? 'Save' : 'Create'}
          </button>
        </>
      }
    >
      <Field label="Name">
        <TextInput value={form.name} onChange={(v) => set({ name: v })} placeholder="My app" autoFocus />
      </Field>
      <div className="form-grid">
        <Field
          label="Expires"
          hint={
            staysExpired
              ? `Expired on ${fmtDate(validUntil)}: the gateway refuses this key until it gets a new date.`
              : form.expiry === 'never'
                ? 'The key works until you disable or delete it.'
                : form.expiry === 'date'
                  ? 'The key works through the end of that day, then the gateway refuses it.'
                  : `On ${fmtDate(validUntil)}, then the gateway refuses it.`
          }
        >
          <Select value={form.expiry} onChange={(v) => setExpiry({ expiry: v, expiryDate: v === 'date' && !form.expiryDate ? localDay(Date.now() + 30 * DAY) : form.expiryDate })} options={EXPIRIES} />
        </Field>
        {form.expiry === 'date' && (
          <Field label="Valid until" error={pastDate ? 'Pick a date in the future.' : validUntil === undefined ? 'Pick a date.' : null}>
            <TextInput type="date" value={form.expiryDate} min={localDay(Date.now())} onChange={(v) => setExpiry({ expiryDate: v })} />
          </Field>
        )}
      </div>
      <Field
        label="Channels"
        hint={
          form.scopeMode === 'all'
            ? 'The key can do everything the channels of the workspace offer.'
            : form.scopeMode === 'selected'
              ? 'The key can only do these operations on these channels. The others do not exist for it.'
              : 'One scope per line: <channel>:<operation>, * standing for anything (orders:*, eu-*:subscribe, *:publish). A channel alone is all its operations.'
        }
        error={form.scopeMode === 'selected' && form.selected.length === 0 ? 'Select at least one operation.' : ruleError ? `'${ruleError}' is not a scope.` : null}
      >
        <div className="stack tight">
          <div>
            <Segmented value={form.scopeMode} onChange={(v) => set({ scopeMode: v })} options={SCOPE_MODES} />
          </div>
          {form.scopeMode === 'selected' && <ScopesChecklist channels={channels} value={form.selected} onChange={(v) => set({ selected: v })} />}
          {form.scopeMode === 'custom' && <LinesInput value={form.rules} onChange={(v) => set({ rules: v })} rows={3} placeholder="orders:*" />}
        </div>
      </Field>
      <Field label="Quotas">
        <label className="check">
          <input type="checkbox" checked={form.override} onChange={(e) => set({ override: e.target.checked })} />
          Override the default quotas for this key
        </label>
      </Field>
      <div className="form-grid">
        <Field label="Requests per second" hint={`default: ${fmtInt(c.default_throttling_quota)}`}>
          <NumberInput value={form.throttlingQuota} disabled={!form.override} onChange={(v) => set({ throttlingQuota: v })} />
        </Field>
        <Field label="Requests per day" hint={`default: ${fmtInt(c.default_daily_quota)}`}>
          <NumberInput value={form.dailyQuota} disabled={!form.override} onChange={(v) => set({ dailyQuota: v })} />
        </Field>
        <Field label="Requests per month" hint={`default: ${fmtInt(c.default_monthly_quota)}`}>
          <NumberInput value={form.monthlyQuota} disabled={!form.override} onChange={(v) => set({ monthlyQuota: v })} />
        </Field>
        <Field label="Enabled" hint={staysExpired ? 'Expired keys stay disabled.' : null}>
          <Toggle value={form.enabled && !staysExpired} disabled={staysExpired} onChange={(v) => set({ enabled: v })} />
        </Field>
      </div>
    </Modal>
  );
}

/**
 * The bearer of a key, the way AI Studio shows it: masked, revealed, copied, or replaced by a new one. Opening it reads
 * the bearer (the reveal is audited); a key just created comes with it.
 */
function RevealModal({ workspace, apikey, fresh: created, onClose, onReset }) {
  const toast = useToast();
  const confirm = useConfirm();
  const [full, setFull] = useState(!!created);
  const [fresh, setFresh] = useState(created || null);
  const [resetting, setResetting] = useState(false);
  const key = useAsync(() => (created ? Promise.resolve(created) : backend.run('keys.reveal', workspace.id, { kid: apikey.client_id })), [apikey.client_id]);
  const current = fresh || key.data || apikey;
  const bearer = current.bearer;
  const validUntil = validUntilOf(current);

  const reset = () => {
    confirm({
      title: `Reset the secret of ${apikey.name}?`,
      message: 'The key gets a new secret. Callers still using the current bearer receive 401 errors within a few seconds.',
      danger: true,
      confirmLabel: 'Reset secret',
    }).then(async (ok) => {
      if (!ok) return;
      setResetting(true);
      try {
        setFresh(await backend.run('keys.resetSecret', workspace.id, { kid: apikey.client_id }));
        setFull(true);
        toast.success('Secret reset: copy the new key');
        if (onReset) onReset();
      } catch (e) {
        toast.error(e);
      } finally {
        setResetting(false);
      }
    });
  };

  return (
    <Modal
      open
      onClose={onClose}
      title={`API key ${apikey.name}`}
      footer={
        <>
          <button className="btn danger left" disabled={resetting || key.loading} onClick={reset} title="Replace the secret of this key">
            <Icon name="refresh" />
            {resetting ? 'Resetting…' : 'Reset secret'}
          </button>
          <button className="btn primary" onClick={onClose}>
            Done
          </button>
        </>
      }
    >
      <p className="muted">
        {fresh && fresh !== created ? 'This is the new key: update your applications with it.' : 'Use this value as the bearer token of your calls (Authorization: Bearer).'} Keep it
        secret.
      </p>
      {isExpired(current) ? (
        <p className="warning-text">This key expired on {fmtDate(validUntil)}: edit it to give it a new date.</p>
      ) : (
        validUntil !== null && <p className="muted small">Valid until {fmtDate(validUntil)}.</p>
      )}
      <ErrorAlert error={key.error} />
      {key.loading && <Loading />}
      {bearer && (
        <>
          <div className="secret">{full ? bearer : bearer.substring(0, bearer.lastIndexOf('_') + 1) + '••••••••••••••••••••••••'}</div>
          <div className="row">
            <CopyButton text={bearer} className="btn sm" label="Copy" />
            <button className="btn sm ghost" onClick={() => setFull(!full)}>
              <Icon name={full ? 'eyeOff' : 'eye'} />
              {full ? 'Hide' : 'Reveal'}
            </button>
          </div>
        </>
      )}
    </Modal>
  );
}

export function KeysPage() {
  const { workspace } = useWorkspace();
  const can = useCan();
  const manage = can('keys:manage');
  const toast = useToast();
  const confirm = useConfirm();
  const [editing, setEditing] = useState(null);
  const [revealing, setRevealing] = useState(null);
  const data = useAsync(async () => {
    const [keys, channels] = await Promise.all([backend.run('keys.list', workspace.id), backend.run('channels.list', workspace.id)]);
    return { keys, channels: channels.filter((c) => c.enabled) };
  }, [workspace.id]);
  const keys = (data.data && data.data.keys) || [];
  const channels = (data.data && data.data.channels) || [];
  const [search, setSearch] = useState('');
  const needle = search.trim().toLowerCase();
  const found = needle ? keys.filter((k) => [k.name, k.client_id, ...(k.scopes || [])].some((v) => (v || '').toLowerCase().includes(needle))) : keys;
  const paged = usePaged(found, 20, needle);

  const toggle = (apikey) => {
    backend
      .run('keys.update', workspace.id, { kid: apikey.client_id, body: { enabled: !apikey.enabled } })
      .then(() => data.reload())
      .catch(toast.error);
  };

  const remove = (apikey) => {
    confirm({ title: `Delete ${apikey.name}?`, message: 'Callers using this key will immediately receive 401 errors.', danger: true, confirmLabel: 'Delete' }).then(async (ok) => {
      if (!ok) return;
      try {
        await backend.run('keys.delete', workspace.id, { kid: apikey.client_id });
        toast.success('API key deleted');
        data.reload();
      } catch (e) {
        toast.error(e);
      }
    });
  };

  return (
    <div className="content">
      <PageHeader title="API Keys" description="Create and manage API keys for this workspace.">
        {manage && (
          <button className="btn primary" onClick={() => setEditing({})}>
            New Key
          </button>
        )}
      </PageHeader>
      {!workspace.settings.keys_required && <div className="alert warning mb">This workspace does not require a key: anyone reaching it may use every channel. See the settings.</div>}
      <ErrorAlert error={data.error} />
      {keys.length > 0 && (
        <div className="row" style={{ marginBottom: 12 }}>
          <input className="input search sm" style={{ maxWidth: 280 }} placeholder="Search name, client id, channel" value={search} onChange={(e) => setSearch(e.target.value)} />
        </div>
      )}
      <div className="card flush">
        <Pager paged={paged} position="top" />
        {data.loading && !data.data && (
          <div style={{ padding: 20 }}>
            <Loading />
          </div>
        )}
        {data.data && keys.length === 0 && (
          <Empty
            title="No API key yet"
            action={
              manage ? (
                <button className="btn primary" onClick={() => setEditing({})}>
                  Create a key
                </button>
              ) : null
            }
          >
            Keys authenticate the calls made to {workspace.base_url}
          </Empty>
        )}
        {keys.length > 0 && found.length === 0 && <Empty>No key matches “{search.trim()}”.</Empty>}
        {found.length > 0 && (
          <div className="table-wrap">
            <table className="table">
              <thead>
                <tr>
                  <th>Name</th>
                  <th>Client id</th>
                  <th>Quotas</th>
                  <th>Expires</th>
                  <th>Status</th>
                  <th />
                </tr>
              </thead>
              <tbody>
                {paged.shown.map((k) => (
                  <tr key={k.client_id}>
                    <td>
                      <span className="row nowrap" style={{ gap: 8 }}>
                        {k.name}
                        <ScopesBadge apikey={k} />
                      </span>
                    </td>
                    <td className="mono truncate" style={{ maxWidth: 260 }}>
                      {k.client_id}
                    </td>
                    <td className="muted">{k.uses_workspace_quotas ? 'default' : `${fmtInt(k.quotas.throttling_quota)}/s · ${fmtInt(k.quotas.daily_quota)}/d`}</td>
                    <td className="nowrap">
                      <Expiry apikey={k} />
                    </td>
                    <td>
                      {isExpired(k) ? (
                        <Toggle value={false} disabled onChange={() => {}} title="Expired: edit the key to give it a new date" />
                      ) : (
                        <Toggle value={k.enabled} disabled={!manage} onChange={() => toggle(k)} title={k.enabled ? 'Enabled' : 'Disabled'} />
                      )}
                    </td>
                    <td className="actions">
                      {can('activity:read') && (
                        <Link className="btn sm icon" to={`/workspaces/${workspace.id}/activity?apikey=${encodeURIComponent(k.client_id)}`} title="Usage of this key">
                          <Icon name="chart" />
                        </Link>
                      )}
                      {manage && (
                        <button className="btn sm icon" onClick={() => setRevealing({ apikey: k })} title="Show or reset the key">
                          <Icon name="key" />
                        </button>
                      )}
                      {manage && (
                        <button className="btn sm" onClick={() => setEditing({ apikey: k })}>
                          Edit
                        </button>
                      )}
                      {manage && (
                        <button className="btn sm ghost" onClick={() => remove(k)}>
                          Delete
                        </button>
                      )}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
        <Pager paged={paged} position="bottom" />
      </div>
      {editing && (
        <KeyModal
          workspace={workspace}
          apikey={editing.apikey}
          channels={channels}
          onClose={() => setEditing(null)}
          onSaved={(created) => {
            setEditing(null);
            data.reload();
            if (created) setRevealing({ apikey: created, fresh: created });
          }}
        />
      )}
      {revealing && <RevealModal workspace={workspace} apikey={revealing.apikey} fresh={revealing.fresh} onClose={() => setRevealing(null)} onReset={() => data.reload()} />}
      {keys.length > 0 && (
        <p className="faint small mt">
          <Badge kind="info">Tip</Badge> New keys and changes are picked up by the gateway within a few seconds.
        </p>
      )}
    </div>
  );
}
