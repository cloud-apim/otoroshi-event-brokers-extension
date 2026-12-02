import { useEffect, useState } from 'react';
import { useStudio } from '../App';
import { Badge, Empty, ErrorAlert, Field, Loading, Modal, PageHeader, Select, TextInput, useToast } from '../components/ui';
import { useRouter } from '../lib/router';
import { backend } from '../lib/backend';
import { hasPermission } from '../lib/platform';
import { baseUrlFor, bootstrap, currentTenant } from '../lib/bootstrap';

export const slugify = (value) =>
  (value || '')
    .toLowerCase()
    .normalize('NFD')
    .replace(/[̀-ͯ]/g, '')
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '')
    .substring(0, 48);

function NewWorkspaceModal({ open, onClose }) {
  const studio = useStudio();
  const toast = useToast();
  const { navigate } = useRouter();
  const [name, setName] = useState('');
  const [description, setDescription] = useState('');
  const [slug, setSlug] = useState('');
  const [saving, setSaving] = useState(false);
  const [organizations, setOrganizations] = useState([]);
  const [organization, setOrganization] = useState('');
  const finalSlug = slugify(slug || name);

  useEffect(() => {
    let alive = true;
    backend.workspaces
      .organizations()
      .then((list) => {
        if (!alive) return;
        const valid = (list || []).filter((o) => o && o.id);
        setOrganizations(valid);
        setOrganization((valid.find((o) => o.id === currentTenant()) || valid[0] || {}).id || '');
      })
      .catch(() => {});
    return () => {
      alive = false;
    };
  }, []);

  const create = () => {
    setSaving(true);
    backend.workspaces
      .create({ name, description, slug: finalSlug, ...(organization ? { organization } : {}) })
      .then((ws) => {
        toast.success('Workspace created');
        studio.reloadWorkspaces();
        onClose();
        navigate(`/workspaces/${ws.id}/brokers`);
      })
      .catch(toast.error)
      .finally(() => setSaving(false));
  };

  return (
    <Modal
      open={open}
      onClose={onClose}
      title="New workspace"
      footer={
        <>
          <button className="btn" onClick={onClose}>
            Cancel
          </button>
          <button className="btn primary" disabled={!name.trim() || saving} onClick={create}>
            {saving ? 'Creating…' : 'Create'}
          </button>
        </>
      }
    >
      {organizations.length > 1 && (
        <Field label="Organization">
          <Select value={organization} onChange={setOrganization} options={organizations.map((o) => ({ value: o.id, label: o.name || o.id }))} />
        </Field>
      )}
      <Field label="Name">
        <TextInput value={name} onChange={setName} placeholder="Shop events" autoFocus />
      </Field>
      <Field label="Description">
        <TextInput value={description} onChange={setDescription} placeholder="What goes through this event API" />
      </Field>
      <Field label={bootstrap.config.exposure === 'path' ? 'Path' : 'Subdomain'} hint="Lowercase letters, digits and hyphens. Empty: from the name.">
        <TextInput value={slug} onChange={(v) => setSlug(v.toLowerCase())} placeholder={slugify(name) || 'shop-events'} />
      </Field>
      <Field label="Base URL">
        <div className="readonly mono">
          <span className="truncate">{baseUrlFor(finalSlug || 'shop-events')}</span>
        </div>
      </Field>
    </Modal>
  );
}

export function WorkspacesPage({ loading, error }) {
  const studio = useStudio();
  const { navigate } = useRouter();
  const [creating, setCreating] = useState(false);
  const workspaces = studio.workspaces;
  const organizations = new Set(workspaces.map((ws) => ws.tenant)).size > 1;
  return (
    <div className="content">
      <PageHeader title="Workspaces" description="Each workspace is an event API: one base URL, its brokers, its channels, its keys, a console and its activity.">
        {hasPermission('workspaces:create') && (
          <button className="btn primary" onClick={() => setCreating(true)}>
            New workspace
          </button>
        )}
      </PageHeader>
      <ErrorAlert error={error} />
      {loading && workspaces.length === 0 && <Loading />}
      {!loading && workspaces.length === 0 && !error && (
        <div className="card">
          <Empty
            title="No workspace yet"
            action={
              <button className="btn primary" onClick={() => setCreating(true)}>
                Create your first workspace
              </button>
            }
          >
            A workspace puts your brokers behind one event API: publish with a POST, consume as JSON lines, server-sent events or over a websocket.
          </Empty>
        </div>
      )}
      <div className="grid cols-3">
        {workspaces.map((ws) => (
          <div key={ws.id} className="card clickable" onClick={() => navigate(`/workspaces/${ws.id}/overview`)}>
            <div className="row between">
              <h3 className="truncate">{ws.name}</h3>
              {!ws.enabled && <Badge>Disabled</Badge>}
            </div>
            <p className="muted small truncate" style={{ marginTop: 6 }}>
              {ws.description || 'No description'}
            </p>
            <p className="mono small faint truncate" style={{ marginTop: 10 }}>
              {ws.base_url}
            </p>
            <div className="row" style={{ marginTop: 10, gap: 6 }}>
              <Badge kind="accent">
                {ws.channels} channel{ws.channels === 1 ? '' : 's'}
              </Badge>
              {organizations && <Badge>{ws.tenant}</Badge>}
            </div>
          </div>
        ))}
      </div>
      {creating && <NewWorkspaceModal open onClose={() => setCreating(false)} />}
    </div>
  );
}
