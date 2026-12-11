import { useEffect, useState } from 'react';
import { archive, day, fixed, liveEnabled, number, shortHost, useRead, utc } from './data';
import { Details, Dialog, Empty, Icon, PageHeading, Source, Switch } from './ui';
import { LineChart } from './chart';
import { Laptop } from './illustrations';

const saved = archive.cluster;
const distributionColors = ['var(--storage-one)', 'var(--storage-two)', 'var(--storage-three)'];
const resourceTime = new Intl.DateTimeFormat('vi-VN', { timeZone: 'UTC', timeStyle: 'medium' });
const quantity = (value, unit, decimals = 2) => Number.isFinite(value) ? `${fixed(value, decimals)} ${unit}` : 'N/A';

function Topology({ live, snapshot, selected, onSelect }) {
  const [active, setActive] = useState(null);
  const nodes = saved.nodes.map((node) => {
    const usesHost = (host) => shortHost(host) === shortHost(node.hostname);
    const worker = snapshot?.spark?.workers?.find((item) => usesHost(item.host));
    const monitor = snapshot?.monitor?.find((item) => item.id === node.id);
    const datanode = snapshot?.hdfs?.inventory?.find((item) => usesHost(item.hostname));
    const yarn = snapshot?.yarn?.some(usesHost);
    const state = live ? worker?.state ?? 'Chưa xác minh' : node.state;
    const role = node.id === 'node-1' ? 'Điều phối, lưu trữ và xử lý' : 'Lưu trữ và xử lý';
    const stats = [
      [live ? 'CPU' : 'CPU TB', quantity(live ? monitor?.cpu : node.cpu, '%', 1)],
      [live ? 'RAM' : 'RAM đỉnh', quantity(live ? monitor?.ram : node.ram, 'GB')],
      ['Spark core', number(live ? worker?.cores : node.cores)],
    ];
    return { node, worker, monitor, datanode, yarn, state, role, stats };
  });
  const detail = nodes.find(({ node }) => node.id === active);
  return <section className="topology-board" aria-labelledby="topology-title">
    <header className="section-heading"><h2 id="topology-title">Topology cụm máy</h2><span className="technology"><Icon name="network" size={16} /> Tailscale</span></header>
    <div className="topology" aria-label="Sơ đồ ba laptop kết nối qua Tailscale">
      <svg className="topology-wires" viewBox="0 0 600 42" preserveAspectRatio="none" aria-hidden="true">
        <path d="M100 42V24Q100 10 114 10H486Q500 10 500 24V42M300 10V42" />
        <circle cx="300" cy="10" r="4" />
      </svg>
      {nodes.map(({ node, state, role, stats }) => <button type="button" className="topology-node" key={node.id}
        onClick={() => { onSelect(node.id); setActive(node.id); }} aria-pressed={selected === node.id} aria-haspopup="dialog">
        <Laptop leader={node.id === 'node-1'} />
        <strong>{node.id}</strong>
        <small className="node-role">{role}</small>
        <span className="node-state" data-live={live} data-state={state}>{state}{!live && ' · bản ghi'}</span>
        <span className="node-specs">{stats.map(([label, value]) => <span key={label}><small>{label}</small><b>{value}</b></span>)}</span>
      </button>)}
    </div>
    {detail && <Dialog drawer title={detail.node.id} onClose={() => setActive(null)}>
      <p>{detail.role} · {detail.state} · {live ? 'Spark Master live' : `Spark Master ${day(saved.workerAt)}`}</p>
      <dl className="facts">
        <div><dt>Hostname</dt><dd>{detail.worker?.host ?? detail.node.hostname}</dd></div>
        {detail.stats.map(([label, value]) => <div key={label}><dt>{label}</dt><dd>{value}</dd></div>)}
        <div><dt>DFS đã dùng</dt><dd>{quantity(detail.datanode?.used / 1e9, 'GB')}</dd></div>
        {live ? <><div><dt>Network I/O</dt><dd>↓ {quantity(detail.monitor?.rxRate, 'MB/s', 1)} · ↑ {quantity(detail.monitor?.txRate, 'MB/s', 1)}</dd></div>
          {detail.monitor && <div><dt>Mẫu agent</dt><dd>{utc(detail.monitor.at)}</dd></div>}</> :
          <div><dt>Network I/O E3</dt><dd>↓ {quantity(detail.node.netRxMB, 'MB', 1)} · ↑ {quantity(detail.node.netTxMB, 'MB', 1)}</dd></div>}
      </dl>
      <h3>Dịch vụ Docker Compose</h3>
      <ul className="service-list">{detail.node.services.map((service) => {
        const verified = live && ((service.name === 'spark-worker' && detail.state === 'ALIVE') ||
          (service.name === 'datanode' && detail.datanode) || (service.name === 'nodemanager' && detail.yarn) ||
          (service.name === 'resourcemanager' && snapshot?.yarn != null) ||
          (service.name === 'namenode' && snapshot?.hdfs) || (service.name === 'spark-master' && snapshot?.spark));
        return <li key={service.name}><span>{service.name}</span><small>{verified ? 'Đã xác minh qua API' : service.profile ? `Compose · ${service.profile}` : 'Compose'}</small></li>;
      })}</ul>
      {!live && <div className="link-list"><Source path={saved.workerSource} at={saved.workerAt}>Spark Master</Source><Source path={saved.monitorSource} at={saved.monitorAt}>Tài nguyên E3</Source></div>}
    </Dialog>}
  </section>;
}

function Storage({ hdfs, workers, live, snapshot }) {
  const cores = workers?.reduce((sum, worker) => sum + (worker.cores ?? 0), 0);
  const stamp = live ? snapshot?.checkedAt ? utc(snapshot.checkedAt) : 'Chờ API' : day(saved.hdfs.at);
  return <section className="storage-panel" aria-labelledby="storage-title">
    <header className="section-heading"><h2 id="storage-title">Lưu trữ HDFS</h2><small title="Mỗi block benchmark có một bản sao">RF 1</small></header>
    <div className="storage-total"><strong>{fixed(saved.storage.bytes / 1e9)} <small>GB</small></strong><span>{number(saved.storage.files)} tệp benchmark · {day(saved.storage.at)}</span></div>
    <div className="stack" aria-label="Tỷ lệ dung lượng benchmark theo node">{saved.nodes.map((node, index) => <span key={node.id} style={{ flexGrow: node.bytes, background: distributionColors[index] }} title={`${node.id} · ${fixed(node.bytes / 1e9)} GB`} />)}</div>
    <ul className="storage-legend">{saved.nodes.map((node, index) => <li key={node.id}>
      <i style={{ background: distributionColors[index] }} /><span>{node.id}</span><strong>{fixed(node.bytes / 1e9)} GB</strong>
    </li>)}</ul>
    <div className="storage-capacity" title={`HDFS · ${stamp}`}><span>Dung lượng / đã dùng · {live ? 'Live' : stamp}</span><strong>{quantity(hdfs?.total / 2 ** 40, 'TiB')} <b>/</b> {quantity(hdfs?.used / 2 ** 30, 'GiB')}</strong></div>
    <Details label="Số liệu và nguồn">
      <dl className="facts">
        <div><dt>Active DataNodes</dt><dd>{number(hdfs?.nodes)}</dd></div>
        <div><dt>Active Spark Workers</dt><dd>{number(workers?.length)}</dd></div>
        <div><dt>Tổng Spark core</dt><dd>{number(cores)}</dd></div>
        {live && <div><dt>Ứng dụng Spark</dt><dd>{number(snapshot?.spark?.activeApps)}</dd></div>}
        <div><dt>Dung lượng HDFS ghi nhận</dt><dd>{stamp}</dd></div>
        {saved.nodes.map((node) => <div key={node.id}><dt>Tệp tại {node.id}</dt><dd>{number(node.files)}</dd></div>)}
      </dl>
      <p><code>{saved.storage.path}</code></p>
      <div className="link-list">
        <Source path={saved.storage.source} at={saved.storage.at}>Phân bố đã kiểm chứng bằng fsck</Source>
        {!live && <Source path="results/cluster/env/cluster_hdfs_report_20261120.txt" at={saved.hdfs.at}>Snapshot dung lượng toàn cụm</Source>}
        {!live && <Source path={saved.workerSource} at={saved.workerAt}>Spark Master</Source>}
      </div>
    </Details>
  </section>;
}

function Resources({ live, snapshot, selected }) {
  const [metric, setMetric] = useState('cpu');
  const [history, setHistory] = useState({});
  useEffect(() => {
    if (!live) { setHistory({}); return; }
    if (!snapshot?.monitor?.length) return;
    setHistory((previous) => {
      const updated = { ...previous };
      for (const sample of snapshot.monitor) {
        const series = previous[sample.id] ?? [];
        if (!series.length || Date.parse(sample.at) > Date.parse(series.at(-1).at)) {
          updated[sample.id] = [...series.slice(-29), sample];
        }
      }
      return updated;
    });
  }, [live, snapshot]);
  const agent = snapshot?.monitor?.find((sample) => sample.id === selected);
  const trace = live ? history[selected] ?? [] : selected === 'node-2' ? saved.trace : [];
  const node = saved.nodes.find((item) => item.id === selected);
  return <section className="resources" aria-labelledby="resources-title">
    <header className="section-heading"><div><h2 id="resources-title">Tài nguyên {selected}</h2>{live
      ? <small>{agent ? `Agent · ${utc(agent.at)}` : trace.length ? `Mẫu cuối · ${utc(trace.at(-1).at)}` : 'Chưa có mẫu từ agent'}</small>
      : <Source path={saved.monitorSource} at={saved.monitorAt}>Bản ghi E3</Source>}</div>
      <Switch label="Chỉ số tài nguyên" value={metric} values={ [['cpu', 'CPU'], ['ram', 'RAM']] } onChange={setMetric} /></header>
    {trace.length ? <LineChart points={trace} lines={[{ key: metric, name: metric.toUpperCase(), color: 'var(--chart-resource)' }]}
      unit={metric === 'cpu' ? '%' : 'GB'} description={`Tài nguyên ${selected}`} height={173} showLegend={false} fillArea
      minimum={0} maximum={metric === 'cpu' ? 100 : Infinity} fixedDomain={metric === 'cpu'} formatTime={(item) => resourceTime.format(new Date(item.at))} /> :
      live ? <Empty status={agent ? 'loading' : 'unavailable'}>{agent ? 'Đang nhận mẫu agent…' : 'Chưa nhận được mẫu tài nguyên từ node này.'}</Empty> :
        <div className="resource-summary"><strong>{metric === 'cpu' ? quantity(node.cpu, '%', 1) : quantity(node.ram, 'GB')}</strong>
          <span>{metric === 'cpu' ? 'CPU trung bình' : 'RAM đỉnh'} · chỉ có số tổng hợp E3</span></div>}
  </section>;
}

export function Cluster({ title, mode, onMode }) {
  const [infrastructure, setInfrastructure] = useState(false);
  const [selected, setSelected] = useState('node-2');
  const live = mode === 'live';
  const state = useRead('/api/cluster', { enabled: live && liveEnabled, interval: 5000 });
  const snapshot = live ? state.data : null;
  const hdfs = live ? snapshot?.hdfs : saved.hdfs;
  const workers = live ? snapshot?.spark?.workers.filter((worker) => worker.state === 'ALIVE') : saved.nodes;
  return <>
    <PageHeading title={title}>
      <button className="quiet" type="button" onClick={() => setInfrastructure(true)} aria-haspopup="dialog">Hạ tầng <Icon name="external" size={15} /></button>
      <Switch label="Nguồn dữ liệu cụm" value={mode} values={ [['recorded', 'Bản ghi'], ['live', 'Live', !liveEnabled]] } onChange={onMode} />
    </PageHeading>
    {live && (!snapshot?.hdfs || !snapshot?.spark) && <Empty status={state.status}>
      {state.status === 'loading' ? 'Đang kiểm tra cụm…' : state.message || 'Chưa kết nối đủ dịch vụ trên cụm.'}
    </Empty>}
    <div className="cluster-layout"><Topology live={live} snapshot={snapshot} selected={selected} onSelect={setSelected} /><Storage hdfs={hdfs} workers={workers} live={live} snapshot={snapshot} /></div>
    <Resources live={live} snapshot={snapshot} selected={selected} />
    {infrastructure && <Dialog title="Giao diện hạ tầng" onClose={() => setInfrastructure(false)}>
      <p>Mở trên node-1 để truy cập các cổng localhost.</p>
      <div className="infra-links">{[['NameNode', 9870], ['Spark Master', 8080], ['Spark History', 18080], ['YARN ResourceManager', 8088]].map(([name, port]) =>
        <a key={port} href={`http://localhost:${port}`} target="_blank" rel="noreferrer"><span>{name}</span><Icon name="external" size={16} /></a>)}</div>
    </Dialog>}
  </>;
}
