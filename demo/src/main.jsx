import { lazy, Suspense, useEffect, useState } from 'react';
import { createRoot } from 'react-dom/client';
import { Batch } from './batch';
import { Cluster } from './cluster';
import { liveEnabled, useRead } from './data';
import { Overview } from './overview';
import { ThemeSwitcher } from './theme-switcher';
import { Empty, Icon, MODES } from './ui';
import './styles.css';

const Streaming = lazy(() => import('./stream').then(({ Streaming }) => ({ default: Streaming })));
const Weather = lazy(() => import('./weather').then(({ Weather }) => ({ default: Weather })));

const views = {
  weather: { name: 'Weather Forecast', icon: 'weather', Component: Weather },
  overview: { name: 'Overview', icon: 'overview', Component: Overview },
  cluster: { name: 'Cluster Monitoring', icon: 'server', Component: Cluster },
  batch: { name: 'Batch Inference', icon: 'layers', Component: Batch },
  stream: { name: 'Streaming Forecast', icon: 'radio', Component: Streaming },
};
const groups = [['Applications', ['weather']], ['Big Data Operations', ['overview', 'cluster', 'batch', 'stream']]];
const weatherIcons = import.meta.glob('./assets/weather/{brand,weather,overview,cluster,batch,stream}.svg', { eager: true, import: 'default', query: '?url' });
const route = () => Object.hasOwn(views, window.location.hash.slice(1)) ? window.location.hash.slice(1) : 'overview';

function App() {
  const [view, setView] = useState(route);
  const [collapsed, setCollapsed] = useState(false);
  const [modes, setModes] = useState({ cluster: 'recorded', batch: 'recorded', stream: 'recorded' });
  useEffect(() => {
    const navigate = () => {
      setView(route());
      window.scrollTo(0, 0);
    };
    window.addEventListener('hashchange', navigate);
    return () => window.removeEventListener('hashchange', navigate);
  }, []);
  const cluster = useRead('/api/cluster', { enabled: liveEnabled, interval: 12000 });
  const connected = Boolean(cluster.data?.hdfs && cluster.data?.spark);
  const partial = Boolean(cluster.data?.hdfs || cluster.data?.spark);
  const connectivity = !liveEnabled ? 'Offline preview' : connected ? 'Cluster connected' : partial ? 'Partially connected' :
    cluster.status === 'loading' ? 'Checking cluster' : 'Cluster disconnected';
  const { Component, name } = views[view];
  const mode = modes[view];
  useEffect(() => { document.title = `${name} · BDWF`; }, [name]);

  const isWeather = view === 'weather';
  const sidebarAction = collapsed ? 'Expand sidebar' : 'Collapse sidebar';
  const navIcon = (id, fallback) => {
    const url = isWeather && weatherIcons[`./assets/weather/${id}.svg`];
    return url ? <img alt="" src={url} /> : <Icon name={fallback} />;
  };

  return <div className="shell" data-view={view} data-sidebar={collapsed ? 'collapsed' : 'expanded'}>
    <aside className="sidebar" lang="en">
      <div className="sidebar-head">
        <a className="brand" href="#overview" aria-label="BDWF Overview"><span className="brand-mark">{isWeather ? navIcon('brand', 'logo') : <Icon name="logo" size={22} />}</span><strong>BDWF</strong></a>
        <button type="button" className="sidebar-toggle icon-button" aria-label={sidebarAction} title={sidebarAction}
          aria-controls="dashboard-navigation" aria-expanded={!collapsed} onClick={() => setCollapsed((value) => !value)}>
          <Icon name={collapsed ? 'sidebarOpen' : 'sidebarClose'} size={17} />
        </button>
      </div>
      {isWeather && <small className="weather-brand-caption">Meteorological Data</small>}
      <nav id="dashboard-navigation" aria-label="Dashboard navigation">{groups.map(([group, keys]) => <div className="sidebar-nav-group" role="group" aria-label={group} key={group}>
        <span className="sidebar-nav-label">{group}</span>
        {keys.map((id) => <a href={`#${id}`} key={id} title={views[id].name} aria-current={view === id ? 'page' : undefined}>
          {navIcon(id, views[id].icon)}<span>{views[id].name}</span></a>)}
      </div>)}</nav>
      <div className="sidebar-footer">
        <span className="connection" data-connected={connected} data-partial={partial}>{connectivity}</span>
        {mode && <small>{MODES[mode]}</small>}
        {isWeather && <small className="weather-sidebar-context">Historical Simulation · UTC</small>}
        <ThemeSwitcher />
      </div>
    </aside>
    <main>
      <div className={`page page-${view}`}><Suspense fallback={<Empty status="loading">{view === 'weather' ? 'Đang mở ứng dụng dự báo…' : 'Đang mở dự báo theo luồng…'}</Empty>}>
        <Component title={name} mode={mode} onMode={(value) => setModes((previous) => ({ ...previous, [view]: value }))} />
      </Suspense></div>
    </main>
  </div>;
}

createRoot(document.getElementById('root')).render(<App />);
