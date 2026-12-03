import { useState } from 'react';
import { useCan, useStudio, useWorkspace } from '../App';
import { Field, LinesInput, PageHeader, TextInput, Toggle, useConfirm, useToast } from '../components/ui';
import { backend } from '../lib/backend';
import { baseUrlFor, bootstrap } from '../lib/bootstrap';
import { useRouter } from '../lib/router';
import { slugify } from './Workspaces';

export function SettingsPage() {
  const { workspace, reload } = useWorkspace();
  const studio = useStudio();
  const can = useCan();
  const toast = useToast();
  const confirm = useConfirm();
  const { navigate } = useRouter();
  const s = workspace.settings;
  const [name, setName] = useState(workspace.name);
  const [description, setDescription] = useState(workspace.description);
  const [slug, setSlug] = useState(workspace.slug);
  const [enabled, setEnabled] = useState(workspace.enabled);
  const [keysRequired, setKeysRequired] = useState(s.keys_required);
  const [cors, setCors] = useState(s.cors_origin || '');
  const [allowed, setAllowed] = useState(s.allowed_ip_addresses || []);
  const [blocked, setBlocked] = useState(s.blocked_ip_addresses || []);
  const [saving, setSaving] = useState(false);
  const writes = can('config:write');
  const save = () => {
    setSaving(true);
    backend
      .run('workspace.update', workspace.id, {
        body: { name, description, slug: slugify(slug), enabled, keys_required: keysRequired, cors_origin: cors || null, allowed_ip_addresses: allowed, blocked_ip_addresses: blocked },
      })
      .then(() => {
        toast.success('Settings saved');
        reload();
      })
      .catch(toast.error)
      .finally(() => setSaving(false));
  };
  const remove = async () => {
    if (
      !(await confirm({
        title: `Delete ${workspace.name}?`,
        message: 'Its route, its api keys, its webhooks and the brokers it owns are deleted. Shared brokers stay. This cannot be undone.',
        danger: true,
        confirmLabel: 'Delete the workspace',
      }))
    )
      return;
    backend
      .run('workspace.delete', workspace.id)
      .then(() => {
        toast.success('Workspace deleted');
        studio.reloadWorkspaces();
        navigate('/');
      })
      .catch(toast.error);
  };
  return (
    <div className="content">
      <PageHeader title="Settings" description="How the event API of this workspace is exposed, and who may reach it.">
        {writes && (
          <button className="btn primary" disabled={!name.trim() || saving} onClick={save}>
            {saving ? 'Saving…' : 'Save'}
          </button>
        )}
      </PageHeader>
      <div className="card mb">
        <h2>General</h2>
        <div className="form-grid" style={{ marginTop: 12 }}>
          <Field label="Name">
            <TextInput value={name} onChange={setName} disabled={!writes} />
          </Field>
          <Field label="Enabled" hint="A disabled workspace answers nothing">
            <Toggle value={enabled} onChange={setEnabled} disabled={!writes} />
          </Field>
        </div>
        <Field label="Description">
          <TextInput value={description} onChange={setDescription} disabled={!writes} />
        </Field>
        <Field label={bootstrap.config.exposure === 'path' ? 'Path' : 'Subdomain'} hint={`Base URL: ${baseUrlFor(slugify(slug) || workspace.slug)}`}>
          <TextInput value={slug} onChange={(v) => setSlug(v.toLowerCase())} disabled={!writes} />
        </Field>
      </div>
      <div className="card mb">
        <h2>Access</h2>
        <div className="form-grid" style={{ marginTop: 12 }}>
          <Field label="API keys required" hint="Off: anyone reaching the workspace may use every channel">
            <Toggle value={keysRequired} onChange={setKeysRequired} disabled={!writes} />
          </Field>
          <Field label="Browser origin (CORS)" hint="The origin web pages may call from (* for any). Empty: no CORS">
            <TextInput value={cors} onChange={setCors} placeholder="https://app.example.com" disabled={!writes} />
          </Field>
        </div>
        <div className="form-grid">
          <Field label="Allowed ip addresses" hint="One address or range per line. Empty: every address">
            <LinesInput value={allowed} onChange={setAllowed} rows={3} disabled={!writes} />
          </Field>
          <Field label="Blocked ip addresses" hint="One address or range per line">
            <LinesInput value={blocked} onChange={setBlocked} rows={3} disabled={!writes} />
          </Field>
        </div>
      </div>
      <div className="card mb">
        <h2>In Otoroshi</h2>
        <p className="muted small" style={{ marginTop: 8 }}>
          The workspace is the route <span className="mono">{workspace.route_id}</span> and the team <span className="mono">{workspace.team_id}</span>, in the organization{' '}
          <span className="mono">{workspace.tenant}</span>.{' '}
          <a className="link" href={`${bootstrap.adminUrl}/routes/${workspace.route_id}?tab=flow`} target="_blank" rel="noreferrer">
            Open the route
          </a>
        </p>
      </div>
      {can('workspace:delete') && (
        <div className="card danger-zone">
          <h2>Danger zone</h2>
          <div className="row between" style={{ marginTop: 10 }}>
            <p className="muted small">Delete the workspace, its route, its keys, its webhooks and the brokers it owns.</p>
            <button className="btn danger" onClick={remove}>
              Delete the workspace
            </button>
          </div>
        </div>
      )}
    </div>
  );
}
