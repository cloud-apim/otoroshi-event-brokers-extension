import { useEffect, useRef, useState } from 'react';
import { bootstrap } from '../lib/bootstrap';
import { platform } from '../lib/platform';
import { initials } from '../lib/format';
import { Link, useRouter } from '../lib/router';
import { Icon } from './icons';
import cloudApimLogo from '../assets/cloud-apim-logo.svg';

// the pages of the workspace menu, each with the permission it needs
export const WORKSPACE_PAGES = [
  { id: 'overview', label: 'Overview', icon: 'grid', permission: 'workspace:read' },
  { id: 'api', label: 'API', icon: 'book', permission: 'workspace:read' },
  { id: 'activity', label: 'Activity', icon: 'chart', permission: 'activity:read' },
  { id: 'logs', label: 'Logs', icon: 'list', permission: 'activity:read' },
  { id: 'console', label: 'Console', icon: 'terminal', permission: 'console:read' },
  { id: 'channels', label: 'Channels', icon: 'layers', permission: 'config:read' },
  { id: 'brokers', label: 'Brokers', icon: 'database', permission: 'config:read' },
  { id: 'keys', label: 'API Keys', icon: 'key', permission: 'config:read' },
  { id: 'webhooks', label: 'Webhooks', icon: 'send', permission: 'config:read' },
  { id: 'settings', label: 'Settings', icon: 'settings', permission: 'config:read' },
];

export const menuOf = (workspace) => WORKSPACE_PAGES.filter((p) => !p.permission || platform.can(p.permission, workspace));

const THEME_OPTIONS = [
  { value: 'light', label: 'Light', icon: 'sun' },
  { value: 'dark', label: 'Dark', icon: 'moon' },
  { value: 'system', label: 'System', icon: 'monitor' },
];

function ThemeMenu({ theme }) {
  const [open, setOpen] = useState(false);
  const ref = useRef(null);
  useEffect(() => {
    if (!open) return;
    const onClick = (e) => ref.current && !ref.current.contains(e.target) && setOpen(false);
    document.addEventListener('mousedown', onClick);
    return () => document.removeEventListener('mousedown', onClick);
  }, [open]);
  const current = THEME_OPTIONS.find((o) => o.value === theme.preference) || THEME_OPTIONS[2];
  return (
    <div className="menu" ref={ref}>
      <button className="theme-btn" onClick={() => setOpen(!open)} title={`Theme: ${current.label}`}>
        <Icon name={current.icon} />
      </button>
      {open && (
        <div className="menu-items">
          {THEME_OPTIONS.map((o) => (
            <button
              key={o.value}
              className={o.value === theme.preference ? 'active' : ''}
              onClick={() => {
                theme.choose(o.value);
                setOpen(false);
              }}
            >
              <Icon name={o.icon} />
              <span className="grow">{o.label}</span>
              {o.value === theme.preference && <Icon name="check" />}
            </button>
          ))}
        </div>
      )}
    </div>
  );
}

export function Topbar({ theme, currentWorkspace }) {
  const { path } = useRouter();
  const user = bootstrap.user;
  const wsBase = currentWorkspace ? `/workspaces/${currentWorkspace.id}` : null;
  const nav = [
    // the overview of the workspace being worked on, the list of the workspaces otherwise
    { label: 'Home', to: wsBase ? `${wsBase}/overview` : '/', active: path === '/' || path.endsWith('/overview') },
    wsBase && { label: 'Console', to: `${wsBase}/console`, active: path.endsWith('/console') },
    wsBase && { label: 'Activity', to: `${wsBase}/activity`, active: path.endsWith('/activity') },
  ].filter(Boolean);
  return (
    <header className="topbar">
      <Link to="/" className="brand" title="Events Studio, by Cloud APIM">
        <img className="brand-mark" src={cloudApimLogo} alt="Cloud APIM" />
        Events Studio
      </Link>
      {platform.experimental && (
        <span className="badge warning experimental" title="Events Studio is new: it does not cover everything the extension can do, and may change">
          Experimental
        </span>
      )}
      <div className="grow" />
      <nav>
        {nav.map((n) => (
          <Link key={n.label} to={n.to} className={n.active ? 'active' : ''}>
            {n.label}
          </Link>
        ))}
        <a href="https://cloud-apim.github.io/otoroshi-event-brokers-extension/docs/features/events-studio" target="_blank" rel="noreferrer">
          Docs
        </a>
      </nav>
      <ThemeMenu theme={theme} />
      {platform.links.admin && (
        <a className="btn sm" href={platform.links.admin} title="Back to the Otoroshi admin console">
          <Icon name="arrowLeft" />
          Back to Otoroshi
        </a>
      )}
      <div className="user" title={user.email}>
        <span className="avatar">{initials(user.name || user.email)}</span>
        <span className="truncate" style={{ maxWidth: 140 }}>
          {user.name || user.email}
        </span>
      </div>
    </header>
  );
}

export function WorkspaceSidebar({ workspace, workspaces, page }) {
  const { navigate } = useRouter();
  return (
    <aside className="sidebar">
      <Link to="/" className="navlink muted">
        <Icon name="arrowLeft" />
        Back to Workspaces
      </Link>
      <select className="ws-switch" value={workspace.id} onChange={(e) => navigate(`/workspaces/${e.target.value}/${page || 'overview'}`)}>
        {(workspaces && workspaces.length ? workspaces : [workspace]).map((ws) => (
          <option key={ws.id} value={ws.id}>
            {ws.name}
          </option>
        ))}
      </select>
      {menuOf(workspace).map((p) => (
        <Link key={p.id} to={`/workspaces/${workspace.id}/${p.id}`} className={`navlink ${page === p.id ? 'active' : ''}`}>
          <Icon name={p.icon} />
          {p.label}
        </Link>
      ))}
    </aside>
  );
}
