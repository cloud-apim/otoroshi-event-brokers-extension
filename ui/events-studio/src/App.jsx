import { createContext, useContext, useEffect, useMemo } from 'react';
import { Topbar, WORKSPACE_PAGES, WorkspaceSidebar } from './components/layout';
import { ConfirmProvider, Empty, ErrorAlert, Loading, ToastProvider, useAsync } from './components/ui';
import { matchPath, RouterProvider, useRouter } from './lib/router';
import { useTheme } from './lib/theme';
import { backend } from './lib/backend';
import { platform } from './lib/platform';
import { WorkspacesPage } from './pages/Workspaces';
import { OverviewPage } from './pages/Overview';
import { ConsolePage } from './pages/Console';
import { ChannelsPage } from './pages/Channels';
import { BrokersPage } from './pages/Brokers';
import { KeysPage } from './pages/Keys';
import { WebhooksPage } from './pages/Webhooks';
import { ActivityPage } from './pages/Activity';
import { LogsPage } from './pages/Logs';
import { ApiPage } from './pages/Api';
import { SettingsPage } from './pages/Settings';

const StudioContext = createContext(null);
export const useStudio = () => useContext(StudioContext);

const WorkspaceContext = createContext(null);
export const useWorkspace = () => useContext(WorkspaceContext);

// what the signed-in user can do on the current workspace (the pages hide what they cannot, the api refuses it)
export function useCan() {
  const { workspace } = useWorkspace();
  return (permission) => platform.can(permission, workspace);
}

const PAGES = {
  overview: OverviewPage,
  console: ConsolePage,
  channels: ChannelsPage,
  brokers: BrokersPage,
  keys: KeysPage,
  webhooks: WebhooksPage,
  activity: ActivityPage,
  logs: LogsPage,
  api: ApiPage,
  settings: SettingsPage,
};

function WorkspaceShell({ wsId, page }) {
  const studio = useStudio();
  const { navigate } = useRouter();
  const ws = useAsync(() => backend.run('workspace.get', wsId), [wsId]);

  useEffect(() => {
    if (ws.error && ws.error.status === 404) navigate('/', { replace: true });
  }, [ws.error, navigate]);

  const value = useMemo(
    () => ({
      workspace: ws.data,
      reload: () => {
        ws.reload();
        studio.reloadWorkspaces();
      },
    }),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [ws.data]
  );

  if (!ws.data) return <div className="content">{ws.loading ? <Loading /> : <ErrorAlert error={ws.error} />}</div>;

  const own = WORKSPACE_PAGES.find((p) => p.id === page) || WORKSPACE_PAGES[0];
  const allowed = !own.permission || platform.can(own.permission, ws.data);
  const Page = PAGES[own.id] || OverviewPage;
  return (
    <WorkspaceContext.Provider value={value}>
      <div className="shell">
        <WorkspaceSidebar workspace={ws.data} workspaces={studio.workspaces} page={own.id} />
        {allowed ? (
          <Page key={`${wsId}-${own.id}`} />
        ) : (
          <div className="content">
            <div className="card">
              <Empty title="Insufficient access">Your rights on this workspace do not give access to this page.</Empty>
            </div>
          </div>
        )}
      </div>
    </WorkspaceContext.Provider>
  );
}

function Routes() {
  const { path } = useRouter();
  const studio = useStudio();
  const m = matchPath('/workspaces/:id/:page', path) || matchPath('/workspaces/:id', path);
  if (m) return <WorkspaceShell wsId={m.id} page={m.page || 'overview'} />;
  return <WorkspacesPage loading={studio.loading} error={studio.error} />;
}

function Studio() {
  const theme = useTheme();
  const { path } = useRouter();
  const workspaces = useAsync(() => backend.workspaces.list(), []);
  const m = matchPath('/workspaces/:id/*', path) || matchPath('/workspaces/:id', path);
  const list = workspaces.data || [];
  const current = m ? list.find((ws) => ws.id === m.id) : null;
  const value = useMemo(
    () => ({ workspaces: list, loading: workspaces.loading, error: workspaces.error, reloadWorkspaces: workspaces.reload }),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [workspaces.data, workspaces.loading, workspaces.error]
  );
  return (
    <StudioContext.Provider value={value}>
      <Topbar theme={theme} currentWorkspace={current} />
      <Routes />
    </StudioContext.Provider>
  );
}

export function App() {
  return (
    <RouterProvider>
      <ToastProvider>
        <ConfirmProvider>
          <Studio />
        </ConfirmProvider>
      </ToastProvider>
    </RouterProvider>
  );
}
