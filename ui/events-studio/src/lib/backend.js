import { routeOf, STUDIO_ADMIN_PATH } from '../core/ops';
import { api, request, STUDIO_API } from './api';
import { currentTenant, switchTenant } from './bootstrap';

// What the pages call: the operations of a workspace (core/ops.js), the workspaces themselves, and the urls the
// console calls. The OSS studio installs the local backend below (main.jsx).
export const backend = {};

export function installBackend(impl) {
  Object.assign(backend, impl);
}

// the studio admin api, through the backoffice session: what it does is checked against the rights of the
// signed-in user
const ADMIN_API = `/bo/api/proxy${STUDIO_ADMIN_PATH}`;

export function localBackend() {
  return {
    run: (name, wsId, input) => {
      const route = routeOf(name, wsId, input);
      return request(route.method, `${ADMIN_API}${route.path}`, route.body);
    },
    workspaces: {
      list: () => api.get(`${ADMIN_API}/workspaces`),
      // a workspace created in another organization is only seen from there: the studio goes there with it
      create: (form) =>
        api.post(`${ADMIN_API}/workspaces`, form).then((ws) => {
          if (form.organization && form.organization !== currentTenant()) switchTenant(form.organization);
          return ws;
        }),
      organizations: () => api.get(`${ADMIN_API}/organizations`),
    },
    // the preferences of the backoffice user (the theme): a json value
    prefs: { set: (key, value) => api.post(`/bo/api/me/preferences/${key}`, JSON.stringify(value)) },
    // the console: the events gateway of the workspace route, called in process for the signed-in user
    urls: {
      proxy: (wsId, path) => `${STUDIO_API}/workspaces/${encodeURIComponent(wsId)}/proxy${path}`,
    },
  };
}
