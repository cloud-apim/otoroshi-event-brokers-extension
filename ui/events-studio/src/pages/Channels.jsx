import { useMemo, useState } from 'react';
import { useCan, useWorkspace } from '../App';
import { Badge, Checks, CopyButton, Empty, ErrorAlert, Field, LinesInput, Loading, Modal, PageHeader, Select, TextInput, Toggle, useAsync, useConfirm, useToast } from '../components/ui';
import { backend } from '../lib/backend';
import { brokerLabel, brokerOf, DEFAULT_OVERRIDES, OPERATIONS } from '../lib/brokers';
import { fmtInt } from '../lib/format';
import { useRouter } from '../lib/router';

const TARGET_KEYS = ['topic', 'topics', 'queue', 'channel', 'stream', 'address'];
// what the form has a field for: the rest of the options is edited as lines
const KNOWN = [...TARGET_KEYS, 'group', 'delivery', 'from', 'reply_to', 'timeout'];

function linesOf(options) {
  return Object.entries(options || {})
    .filter(([k]) => !KNOWN.includes(k))
    .map(([k, v]) => `${k}=${v}`);
}

function optionsOf(lines) {
  return Object.fromEntries(
    (lines || [])
      .map((l) => {
        const idx = l.indexOf('=');
        return idx > 0 ? [l.substring(0, idx).trim(), l.substring(idx + 1).trim()] : null;
      })
      .filter(Boolean)
  );
}

function ChannelModal({ workspace, channel, onClose, onSaved }) {
  const toast = useToast();
  const creating = !channel;
  const available = useAsync(() => backend.run('connections.available', workspace.id), [workspace.id]);
  const options = (channel && channel.options) || {};
  const [name, setName] = useState(channel ? channel.name : '');
  const [description, setDescription] = useState(channel ? channel.description : '');
  const [enabled, setEnabled] = useState(channel ? channel.enabled : true);
  const [connection, setConnection] = useState(channel ? channel.connection : '');
  const [targetKey, setTargetKey] = useState(TARGET_KEYS.find((k) => options[k] !== undefined) || '');
  const [target, setTarget] = useState(TARGET_KEYS.map((k) => options[k]).find((v) => v !== undefined) || '');
  const [group, setGroup] = useState(options.group || '');
  const [delivery, setDelivery] = useState(options.delivery || '');
  const [from, setFrom] = useState(options.from || '');
  const [replyTo, setReplyTo] = useState(options.reply_to || '');
  const [timeout, setTimeoutValue] = useState(options.timeout || '');
  const [extra, setExtra] = useState(linesOf(options));
  const [operations, setOperations] = useState(channel ? channel.operations : ['publish', 'subscribe']);
  const [overrides, setOverrides] = useState(channel ? channel.allowed_overrides : DEFAULT_OVERRIDES);
  const [topics, setTopics] = useState(channel ? channel.allowed_topics : []);
  const [saving, setSaving] = useState(false);

  const connections = available.data || [];
  const current = connections.find((c) => c.id === connection);
  const spec = brokerOf(current ? current.broker : 'kafka');
  const key = targetKey || spec.target.key;

  const save = () => {
    const all = {
      ...optionsOf(extra),
      ...(target.trim() ? { [key]: target.trim() } : {}),
      ...(group.trim() ? { group: group.trim() } : {}),
      ...(delivery ? { delivery } : {}),
      ...(from ? { from } : {}),
      ...(operations.includes('request') && replyTo.trim() ? { reply_to: replyTo.trim() } : {}),
      ...(operations.includes('request') && String(timeout).trim() ? { timeout: String(timeout).trim() } : {}),
    };
    const body = { name: name.trim(), description, enabled, connection, operations, options: all, allowed_overrides: overrides, allowed_topics: topics };
    setSaving(true);
    (creating ? backend.run('channels.create', workspace.id, { body }) : backend.run('channels.update', workspace.id, { name: channel.name, body }))
      .then(() => {
        toast.success(creating ? 'Channel opened' : 'Channel saved');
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
      title={creating ? 'Open a channel' : `Edit ${channel.name}`}
      footer={
        <>
          <button className="btn" onClick={onClose}>
            Cancel
          </button>
          <button className="btn primary" disabled={!name.trim() || !connection || operations.length === 0 || saving} onClick={save}>
            {saving ? 'Saving…' : 'Save'}
          </button>
        </>
      }
    >
      <div className="form-grid">
        <Field label="Name" hint="A segment of the paths: letters, digits, '.', '_', '~' and '-'">
          <TextInput value={name} onChange={setName} placeholder="orders" autoFocus />
        </Field>
        <Field label="Enabled">
          <Toggle value={enabled} onChange={setEnabled} />
        </Field>
      </div>
      <Field label="Description">
        <TextInput value={description} onChange={setDescription} placeholder="Orders, as they are placed" />
      </Field>
      <Field label="Broker" hint="A connection of the workspace, or one the gateway shares">
        <Select
          value={connection}
          onChange={setConnection}
          placeholder={available.loading ? 'Loading…' : 'Pick a connection'}
          options={connections.map((c) => ({ value: c.id, label: `${c.name} (${brokerLabel(c.broker)}${c.owned ? '' : ', shared'})` }))}
        />
      </Field>
      <div className="form-grid">
        <Field label="Where" hint="What the channel reads and writes on the broker">
          <Select value={key} onChange={setTargetKey} options={TARGET_KEYS.map((k) => ({ value: k, label: k }))} />
        </Field>
        <Field label={spec.target.label}>
          <TextInput value={target} onChange={setTarget} placeholder={spec.target.placeholder} />
        </Field>
      </div>
      <Field label="Operations">
        <Checks options={OPERATIONS.map((o) => ({ value: o.value, label: o.label }))} value={operations} onChange={setOperations} />
      </Field>
      {operations.includes('subscribe') && (
        <div className="form-grid">
          <Field label="Group" hint="Consumers of a group share the events. ${apikey.clientId}: one group per key">
            <TextInput value={group} onChange={setGroup} placeholder="${apikey.clientId}" />
          </Field>
          <Field label="Delivery">
            <Select
              value={delivery}
              onChange={setDelivery}
              options={[
                { value: '', label: 'at most once (default)' },
                { value: 'at-least-once', label: 'at least once (acked when handed over)' },
              ]}
            />
          </Field>
          <Field label="Start from">
            <Select
              value={from}
              onChange={setFrom}
              options={[
                { value: '', label: 'latest (default)' },
                { value: 'earliest', label: 'earliest' },
              ]}
            />
          </Field>
        </div>
      )}
      {operations.includes('request') && (
        <div className="form-grid">
          <Field label="Replies on" hint="Where the service answering publishes its replies">
            <TextInput value={replyTo} onChange={setReplyTo} placeholder="quote-replies" />
          </Field>
          <Field label="Timeout (ms)">
            <TextInput value={timeout} onChange={setTimeoutValue} placeholder="10000" />
          </Field>
        </div>
      )}
      <Field label="Other options" hint="One key=value per line: what only the broker understands (key, partition, exchange, routing_key, qos, ...). Values may hold expressions">
        <LinesInput value={extra} onChange={setExtra} rows={3} placeholder="exchange=amq.topic" />
      </Field>
      <div className="form-grid">
        <Field label="Options callers may set" hint="With x-ca-event-broker-opts-* query params and headers. * for all">
          <LinesInput value={overrides} onChange={setOverrides} rows={3} />
        </Field>
        <Field label="Topics callers may name" hint="Glob patterns, when they may name one. Empty: any">
          <LinesInput value={topics} onChange={setTopics} rows={3} placeholder="orders-*" />
        </Field>
      </div>
    </Modal>
  );
}

export function ChannelsPage() {
  const { workspace } = useWorkspace();
  const can = useCan();
  const toast = useToast();
  const confirm = useConfirm();
  const { navigate } = useRouter();
  const list = useAsync(() => backend.run('channels.list', workspace.id), [workspace.id]);
  const connections = useAsync(() => backend.run('connections.list', workspace.id), [workspace.id]);
  const [editing, setEditing] = useState(null);
  const channels = list.data || [];
  const byId = useMemo(() => Object.fromEntries((connections.data || []).map((c) => [c.id, c])), [connections.data]);
  const remove = async (c) => {
    if (!(await confirm({ title: `Delete ${c.name}?`, message: 'Its endpoints answer 404 from now on. A webhook reading it must go first.', danger: true, confirmLabel: 'Delete' }))) return;
    backend
      .run('channels.delete', workspace.id, { name: c.name })
      .then(() => {
        toast.success('Channel deleted');
        list.reload();
      })
      .catch(toast.error);
  };
  return (
    <div className="content">
      <PageHeader title="Channels" description="The names callers use, each bound to a broker: publish, subscribe, request reply, under the policy of the channel.">
        {can('config:write') && (
          <button className="btn primary" onClick={() => setEditing('new')}>
            Open a channel
          </button>
        )}
      </PageHeader>
      <ErrorAlert error={list.error} />
      {list.loading && !list.data && <Loading />}
      {list.data && channels.length === 0 && (
        <div className="card">
          <Empty title="No channel yet">A channel is what callers use: /channels/&lt;name&gt;/events.</Empty>
        </div>
      )}
      {channels.length > 0 && (
        <div className="card flush">
          <div className="table-wrap">
            <table className="table">
              <thead>
                <tr>
                  <th>Channel</th>
                  <th>Broker</th>
                  <th>Where</th>
                  <th>Operations</th>
                  <th>Published</th>
                  <th>Consumed</th>
                  <th />
                </tr>
              </thead>
              <tbody>
                {channels.map((c) => {
                  const where = Object.entries(c.options || {}).find(([k]) => TARGET_KEYS.includes(k));
                  const conn = byId[c.connection];
                  return (
                    <tr key={c.name}>
                      <td>
                        <div className="mono">{c.name}</div>
                        <div className="faint small">{c.description}</div>
                      </td>
                      <td>{conn ? `${conn.name}` : <span className="faint mono small">{c.connection}</span>}</td>
                      <td className="mono small">{where ? `${where[0]}: ${where[1]}` : <span className="faint">default</span>}</td>
                      <td>
                        <div className="row" style={{ gap: 4 }}>
                          {!c.enabled && <Badge>disabled</Badge>}
                          {c.operations.map((o) => (
                            <Badge key={o} kind="accent">
                              {o}
                            </Badge>
                          ))}
                        </div>
                      </td>
                      <td>{fmtInt((c.traffic || {}).published || 0)}</td>
                      <td>{fmtInt((c.traffic || {}).consumed || 0)}</td>
                      <td>
                        <div className="row" style={{ gap: 6, justifyContent: 'flex-end' }}>
                          <CopyButton text={c.endpoints.events} className="btn sm" label="URL" title="Copy the url of its events" />
                          {can('console:read') && (
                            <button className="btn sm" onClick={() => navigate(`/workspaces/${workspace.id}/console?channel=${encodeURIComponent(c.name)}`)}>
                              Try it
                            </button>
                          )}
                          {can('config:write') && (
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
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        </div>
      )}
      <p className="muted small" style={{ marginTop: 12 }}>
        Published and consumed: on this node, since it started. The history is in the activity.
      </p>
      {editing && (
        <ChannelModal
          workspace={workspace}
          channel={editing === 'new' ? null : editing}
          onClose={() => setEditing(null)}
          onSaved={() => {
            setEditing(null);
            list.reload();
          }}
        />
      )}
    </div>
  );
}
