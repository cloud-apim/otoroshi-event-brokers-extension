// The operations of an Events Studio workspace. Each one names the access it needs and the route of the studio
// admin api (studio/api.scala) that serves it: that api builds and reads the entities of the workspace, with the
// rights of its caller. The OSS studio calls the route through the backoffice (lib/backend.js); an enterprise
// edition would check the access of its user first, then call the same route. Nothing here depends on the
// browser, and `npm test` checks every route here is one the api serves.

// where the studio admin api is served
export const STUDIO_ADMIN_PATH = '/api/extensions/cloud-apim/extensions/event-brokers/studio';

// the permissions on a workspace (what `permissions` of a workspace holds, see `permissionsOn` in api.scala)
export const PERMISSIONS = [
  'workspace:read',
  'config:read',
  'activity:read',
  'console:read',
  'config:write',
  'console:write',
  'keys:manage',
  'workspace:delete',
];

const METHODS = ['GET', 'POST', 'PUT', 'PATCH', 'DELETE'];

// An operation without a known access or a route fails the loading of the whole registry: nothing runs with an
// access nobody decided.
function defineOps(ops) {
  Object.entries(ops).forEach(([name, op]) => {
    if (!PERMISSIONS.includes(op.access)) throw new Error(`the operation '${name}' declares no known access`);
    if (!METHODS.includes(op.method) || typeof op.path !== 'string') throw new Error(`the operation '${name}' has no route`);
  });
  return Object.freeze(ops);
}

// `path` is relative to the workspace (`/workspaces/:ws`), its `:params` come from the input of the call. `audit`
// marks the writes, `secretOnce` what gives a bearer the only time it is shown without being revealed, `reveals` the
// read giving it on demand.
export const ops = defineOps({
  // workspace
  'workspace.get': { access: 'workspace:read', method: 'GET', path: '' },
  'workspace.update': { access: 'config:write', method: 'PATCH', path: '', audit: true },
  'workspace.delete': { access: 'workspace:delete', method: 'DELETE', path: '', audit: true },

  // brokers: the connections the workspace owns, and the shared ones its channels name
  'connections.list': { access: 'config:read', method: 'GET', path: '/connections' },
  'connections.available': { access: 'config:read', method: 'GET', path: '/connections/_available' },
  'connections.template': { access: 'config:write', method: 'GET', path: '/connections/_template' },
  'connections.get': { access: 'config:read', method: 'GET', path: '/connections/:cid' },
  'connections.create': { access: 'config:write', method: 'POST', path: '/connections', audit: true },
  'connections.update': { access: 'config:write', method: 'PUT', path: '/connections/:cid', audit: true },
  'connections.delete': { access: 'config:write', method: 'DELETE', path: '/connections/:cid', audit: true },
  'connections.lag': { access: 'activity:read', method: 'GET', path: '/connections/:cid/_lag' },

  // channels: the config of the events gateway of the route
  'channels.list': { access: 'config:read', method: 'GET', path: '/channels' },
  'channels.get': { access: 'config:read', method: 'GET', path: '/channels/:name' },
  'channels.create': { access: 'config:write', method: 'POST', path: '/channels', audit: true },
  'channels.update': { access: 'config:write', method: 'PUT', path: '/channels/:name', audit: true },
  'channels.delete': { access: 'config:write', method: 'DELETE', path: '/channels/:name', audit: true },
  // what a channel holds, nothing acked
  'channels.peek': { access: 'console:read', method: 'GET', path: '/channels/:name/_peek' },

  // api keys
  'keys.list': { access: 'config:read', method: 'GET', path: '/apikeys' },
  'keys.get': { access: 'config:read', method: 'GET', path: '/apikeys/:kid' },
  // the bearer of a key, the only read giving it (audited)
  'keys.reveal': { access: 'keys:manage', method: 'GET', path: '/apikeys/:kid/_reveal', audit: true, reveals: true },
  'keys.create': { access: 'keys:manage', method: 'POST', path: '/apikeys', audit: true, secretOnce: true },
  'keys.update': { access: 'keys:manage', method: 'PUT', path: '/apikeys/:kid', audit: true },
  'keys.resetSecret': { access: 'keys:manage', method: 'POST', path: '/apikeys/:kid/_reset-secret', audit: true, secretOnce: true },
  'keys.delete': { access: 'keys:manage', method: 'DELETE', path: '/apikeys/:kid', audit: true },

  // webhooks
  'webhooks.list': { access: 'config:read', method: 'GET', path: '/webhooks' },
  'webhooks.get': { access: 'config:read', method: 'GET', path: '/webhooks/:wid' },
  'webhooks.create': { access: 'config:write', method: 'POST', path: '/webhooks', audit: true },
  'webhooks.update': { access: 'config:write', method: 'PUT', path: '/webhooks/:wid', audit: true },
  'webhooks.delete': { access: 'config:write', method: 'DELETE', path: '/webhooks/:wid', audit: true },
  'webhooks.status': { access: 'activity:read', method: 'GET', path: '/webhooks/:wid/_status' },

  // activity, always narrowed to the workspace by the api
  'analytics.query': { access: 'activity:read', method: 'POST', path: '/analytics/_query' },
  'live.get': { access: 'activity:read', method: 'GET', path: '/live' },

  // the AsyncAPI document of every channel
  'asyncapi.get': { access: 'workspace:read', method: 'GET', path: '/asyncapi' },
});

// one segment of a path: `encodeURIComponent` leaves `.` and `..` as they are, and a url resolves them
function segment(name, param, value) {
  const text = String(value);
  if (text === '.' || text === '..') throw new Error(`the operation '${name}' got an invalid '${param}'`);
  return encodeURIComponent(text);
}

/**
 * The http call of an operation: `input` gives the `:params` of its path by name, `query` (values left out when
 * null, undefined or false) and `body`.
 */
export function routeOf(name, wsId, input = {}) {
  const op = Object.hasOwn(ops, name) ? ops[name] : null;
  if (!op) throw new Error(`unknown operation '${name}'`);
  const path = op.path.replace(/:([a-z]+)/g, (_, param) => {
    const value = input[param];
    if (value === undefined || value === null || value === '') throw new Error(`the operation '${name}' needs '${param}'`);
    return segment(name, param, value);
  });
  const query = Object.entries(input.query || {})
    .filter(([, value]) => value !== undefined && value !== null && value !== false)
    .map(([key, value]) => `${encodeURIComponent(key)}=${encodeURIComponent(String(value))}`)
    .join('&');
  return { method: op.method, path: `/workspaces/${segment(name, 'workspace', wsId)}${path}${query ? `?${query}` : ''}`, body: input.body };
}
