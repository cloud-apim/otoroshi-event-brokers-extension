// Values injected by the html page served by the extension (see studio/studio.scala). On the vite dev server
// they are fetched from the extension instead (see `loadBootstrap`).

const DEFAULT_CONFIG = {
  enabled: true,
  domain: 'oto.tools',
  exposure: 'subdomain',
  public_scheme: 'http',
  public_port: '',
  default_throttling_quota: 10000000,
  default_daily_quota: 10000000,
  default_monthly_quota: 10000000,
};

export const bootstrap = {
  basePath: '/extensions/cloud-apim/events-studio',
  adminUrl: '/bo/dashboard',
  extensionId: 'cloud-apim.extensions.EventBrokers',
  user: { email: 'unknown', name: 'unknown', superAdmin: false, rights: [] },
  config: DEFAULT_CONFIG,
  otoroshi: { version: 'dev' },
};

function apply(values) {
  Object.assign(bootstrap, values, { config: { ...DEFAULT_CONFIG, ...((values && values.config) || {}) } });
}

const OTOROSHI = () => (import.meta.env.DEV ? import.meta.env.VITE_OTOROSHI_URL || 'http://otoroshi.oto.tools:9999' : '');

export async function loadBootstrap() {
  if (window.__EVENTS_STUDIO__) {
    apply(window.__EVENTS_STUDIO__);
    return;
  }
  const res = await fetch('/extensions/cloud-apim/extensions/event-brokers/studio/bootstrap', { credentials: 'include' });
  if (res.status === 401) {
    window.location.href = `${OTOROSHI()}/bo/dashboard`;
    throw new Error('not logged in');
  }
  apply(await res.json());
  if (import.meta.env.DEV) bootstrap.adminUrl = `${OTOROSHI()}/bo/dashboard`;
}

export function currentTenant() {
  try {
    return window.localStorage.getItem('Otoroshi-Tenant') || 'default';
  } catch (e) {
    return 'default';
  }
}

// works in another tenant from now on, the backoffice too (it reads the same entry)
export function switchTenant(tenant) {
  try {
    window.localStorage.setItem('Otoroshi-Tenant', tenant);
  } catch (e) {
    // the studio keeps working in its tenant
  }
}

// where a slug would be exposed (see `exposureFor` in api.scala)
export function baseUrlFor(slug) {
  const c = bootstrap.config;
  const host = c.exposure === 'path' ? `${c.domain}${c.public_port || ''}/${slug}` : `${slug}.${c.domain}${c.public_port || ''}`;
  return `${c.public_scheme}://${host}`;
}
