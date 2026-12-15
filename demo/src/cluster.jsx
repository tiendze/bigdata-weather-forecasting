import { useEffect, useState } from 'react';
import { archive, fixed, liveEnabled, number, shortHost, useRead, utc } from './data';
import { Dialog, Empty, Icon, PageHeading, Source, Switch } from './ui';
import { LineChart } from './chart';
import { Laptop } from './illustrations';
import './cluster.css';

const saved = archive.cluster;
const resourceTime = new Intl.DateTimeFormat('vi-VN', { timeZone: 'UTC', timeStyle: 'medium' });
const quantity = (value, unit, decimals = 2) => Number.isFinite(value) ? `${fixed(value, decimals)} ${unit}` : '—';
const billions = (bytes) => Number.isFinite(bytes) ? bytes / 1e9 : null;
const binary = (bytes, power) => Number.isFinite(bytes) ? bytes / 2 ** power : null;

const monitorSource = (monitor) => monitor.source === 'jmx' ? 'DataNode JMX · RAM gồm cache' : 'Agent';

function readNode(node, live, snapshot) {
  const usesHost = (host) => shortHost(host) === shortHost(node.hostname);
  const worker = snapshot?.spark?.workers?.find((item) => usesHost(item.host));
  const monitor = snapshot?.monitor?.find((item) => item.id === node.id);
  const datanode = snapshot?.hdfs?.inventory?.find((item) => usesHost(item.hostname));
  const cores = live ? worker?.cores : node.cores;
  return {
    node, worker, monitor, datanode,
    role: node.id === 'node-1' ? 'Điều phối, lưu trữ và xử lý' : 'Lưu trữ và xử lý',
    state: live ? worker?.state ?? 'Chưa xác minh' : node.state,
    metrics: [
      [live ? 'CPU' : 'CPU TB', quantity(live ? monitor?.cpu : node.cpu, '%', 1), 'CPU trung bình'],
      [live ? 'RAM' : 'RAM đỉnh', quantity(live ? monitor?.ram : node.ram, 'GB')],
      ['Spark cores', Number.isFinite(cores) ? number(cores) : '—'],
    ],
  };
}

function NodeStatus({ live, state }) {
  return <span className="cluster-node-state" data-online={live && state === 'ALIVE'}>
    {state}{!live && ' · bản ghi'}
  </span>;
}

function Topology({ nodes, live, snapshot, selected, onSelect }) {
  return <section className="cluster-topology" aria-labelledby="topology-title">
    <header className="section-heading">
      <h2 id="topology-title">Cụm máy</h2>
      <span className="cluster-network"><Icon name="network" size={16} /> Tailscale</span>
    </header>
    <div className="cluster-topology-grid">
      <svg className="cluster-topology-wires" viewBox="0 0 600 30" preserveAspectRatio="none" aria-hidden="true">
        <path d="M100 30V9H500V30M300 9V30" />
        <circle cx="300" cy="9" r="3" />
      </svg>
      {nodes.map(({ node, state, role, metrics }) => (
        <button type="button" className="cluster-node" key={node.id} onClick={() => onSelect(node.id)}
          aria-pressed={selected === node.id} aria-haspopup="dialog">
          <Laptop />
          <strong className="cluster-node-name">{node.id}</strong>
          <span className="cluster-node-role">{role}</span>
          <NodeStatus live={live} state={state} />
          <span className="cluster-node-metrics">
            {metrics.map(([label, value, expanded]) => <span key={label}>
              <span className="cluster-metric-label" title={!live ? expanded : undefined}>{label}</span>
              <b>{value}</b>
            </span>)}
          </span>
        </button>
      ))}
    </div>
    <div className="cluster-sources">
      {live ? <>
        <span>Spark Master · {snapshot?.spark ? utc(snapshot.checkedAt) : 'Chưa xác minh'}</span>
        <span>CPU/RAM từ agent hoặc DataNode JMX</span>
      </> : <>
        <Source path={saved.workerSource} at={saved.workerAt}>Spark Master</Source>
        <Source path={saved.monitorSource} at={saved.monitorAt}>CPU/RAM bản ghi</Source>
      </>}
    </div>
  </section>;
}

function NodeDrawer({ detail, live, snapshot, onClose }) {
  const { node, worker, monitor, datanode, role, state, metrics } = detail;
  const verifiedServices = new Set();
  if (live) {
    if (state === 'ALIVE') verifiedServices.add('spark-worker');
    if (datanode) verifiedServices.add('datanode');
    if (snapshot?.yarn?.some((host) => shortHost(host) === shortHost(node.hostname))) {
      verifiedServices.add('nodemanager');
    }
    if (snapshot?.yarn != null) verifiedServices.add('resourcemanager');
    if (snapshot?.hdfs) verifiedServices.add('namenode');
    if (snapshot?.spark) verifiedServices.add('spark-master');
  }
  return <Dialog drawer title={node.id} onClose={onClose}>
    <div className="cluster-node-detail">
      <div className="cluster-detail-lead"><p>{role}</p><NodeStatus live={live} state={state} /></div>
      <section>
        <h3>Máy và tài nguyên</h3>
        <dl className="cluster-detail-facts">
          <div><dt>Hostname</dt><dd>{worker?.host ?? node.hostname}</dd></div>
          {metrics.map(([label, value, expanded]) => <div key={label}><dt>{!live && expanded ? expanded : label}</dt><dd>{value}</dd></div>)}
        </dl>
        <div className="cluster-sources">
          {live ? <>
            <span>Spark Master · {snapshot?.spark ? utc(snapshot.checkedAt) : 'Chưa xác minh'}</span>
            <span>{monitor ? `${monitorSource(monitor)} · ${utc(monitor.at)}` : 'CPU/RAM · Chưa có mẫu'}</span>
          </> : <>
            <Source path={saved.workerSource} at={saved.workerAt}>Spark Master</Source>
            <Source path={saved.monitorSource}>CPU/RAM · {utc(saved.monitorAt)}</Source>
          </>}
        </div>
      </section>
      <section>
        <h3>Lưu trữ và mạng</h3>
        <dl className="cluster-detail-facts">
          <div><dt>DFS đã dùng</dt><dd>{live ? quantity(billions(datanode?.used), 'GB') : 'Chỉ hiện khi có dữ liệu Live'}</dd></div>
          <div><dt>Network I/O</dt><dd>{live
            ? <>Nhận {quantity(monitor?.rxRate, 'MB/s', 1)} · Gửi {quantity(monitor?.txRate, 'MB/s', 1)}</>
            : <>Nhận {quantity(node.netRxMB, 'MB', 1)} · Gửi {quantity(node.netTxMB, 'MB', 1)}</>}</dd></div>
        </dl>
        <div className="cluster-sources">
          {live ? <span>NameNode JMX · {snapshot?.hdfs ? utc(snapshot.checkedAt) : 'Chưa xác minh'}</span>
            : <Source path={saved.monitorSource}>Network I/O bản ghi · {utc(saved.monitorAt)}</Source>}
        </div>
      </section>
      <section>
        <h3>Dịch vụ Docker Compose</h3>
        <ul className="cluster-service-list">{node.services.map((service) => <li key={service.name}>
          <code>{service.name}</code>
          <small>{verifiedServices.has(service.name) ? 'Đã xác minh qua API'
            : service.profile ? `Compose · ${service.profile}` : 'Compose'}</small>
        </li>)}</ul>
        <div className="cluster-sources">
          <Source path={node.id === 'node-1' ? 'infra/compose/node1.yaml' : 'infra/compose/worker.yaml'}>
            Cấu hình Docker Compose
          </Source>
        </div>
      </section>
    </div>
  </Dialog>;
}

function Storage({ hdfs, live, snapshot }) {
  return <section className="cluster-storage" aria-labelledby="storage-title">
    <header className="section-heading"><h2 id="storage-title">Lưu trữ HDFS</h2></header>
    <div className="cluster-capacity">
      <h3>{live ? 'Dung lượng hiện tại · Live' : 'Dung lượng toàn cụm · Bản ghi'}</h3>
      <dl>
        <div><dt>Đã dùng</dt><dd>{quantity(binary(hdfs?.used, 30), 'GiB')}</dd></div>
        <div><dt>Dung lượng cấu hình</dt><dd>{quantity(binary(hdfs?.total, 40), 'TiB')}</dd></div>
      </dl>
      <div className="cluster-sources">
        {live ? <span>NameNode JMX · {hdfs ? utc(snapshot?.checkedAt) : 'Chưa có dữ liệu'}</span>
          : <Source path={saved.hdfs.source} at={saved.hdfs.at}>Báo cáo HDFS</Source>}
        {Number.isFinite(hdfs?.nodes) && <span>{number(hdfs.nodes)} DataNode</span>}
      </div>
    </div>
    <div className="cluster-placement">
      <div className="cluster-placement-head">
        <h3>Phân bổ tệp benchmark</h3>
        <span>RF {saved.storage.replication}</span>
      </div>
      <p><strong>{quantity(billions(saved.storage.bytes), 'GB')}</strong> · {number(saved.storage.files)} tệp</p>
      <div className="cluster-distribution" aria-hidden="true">
        {saved.nodes.map((node) => <span key={node.id} style={{ flexGrow: node.bytes / saved.storage.bytes }} />)}
      </div>
      <table className="cluster-placement-table" aria-label="Phân bổ tệp benchmark theo node">
        <thead><tr><th scope="col">Node</th><th scope="col">Tệp</th><th scope="col">Dung lượng</th></tr></thead>
        <tbody>{saved.nodes.map((node) => <tr key={node.id}>
          <th scope="row"><span className="cluster-placement-key" aria-hidden="true" />{node.id}</th>
          <td>{number(node.files)}</td><td>{quantity(billions(node.bytes), 'GB')}</td>
        </tr>)}</tbody>
      </table>
      <div className="cluster-sources">
        <Source path={saved.storage.source} at={saved.storage.at}>Đối chiếu vị trí bằng fsck</Source>
      </div>
    </div>
  </section>;
}

function LiveResources({ snapshot, selected }) {
  const [metric, setMetric] = useState('cpu');
  const [history, setHistory] = useState({});
  useEffect(() => {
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
  }, [snapshot]);
  const agent = snapshot?.monitor?.find((sample) => sample.id === selected);
  const trace = history[selected] ?? [];
  return <section className="cluster-live-resources" aria-labelledby="resources-title">
    <header className="section-heading"><div><h2 id="resources-title">Tài nguyên {selected}</h2>
      <small>{agent ? `${monitorSource(agent)} · ${utc(agent.at)}` : trace.length ? `Mẫu cuối · ${utc(trace.at(-1).at)}` : 'Chưa có mẫu'}</small>
    </div><Switch label="Chỉ số tài nguyên" value={metric} values={ [['cpu', 'CPU'], ['ram', 'RAM']] } onChange={setMetric} /></header>
    {trace.length ? <LineChart points={trace} lines={[{ key: metric, name: metric.toUpperCase(), color: 'var(--chart-resource)' }]}
      unit={metric === 'cpu' ? '%' : 'GB'} description={`Tài nguyên ${selected}`} height={173} showLegend={false} fillArea
      minimum={0} maximum={metric === 'cpu' ? 100 : Infinity} fixedDomain={metric === 'cpu'} formatTime={(item) => resourceTime.format(new Date(item.at))} />
      : <Empty status={agent ? 'loading' : 'unavailable'}>{agent ? 'Đang nhận mẫu tài nguyên…' : 'Chưa nhận được mẫu tài nguyên từ node này.'}</Empty>}
  </section>;
}

export function Cluster({ title, mode, onMode }) {
  const [infrastructure, setInfrastructure] = useState(false);
  const [selected, setSelected] = useState('node-2');
  const [active, setActive] = useState(null);
  const live = mode === 'live';
  const state = useRead('/api/cluster', { enabled: live && liveEnabled, interval: 5000 });
  const snapshot = live ? state.data : null;
  const hdfs = live ? snapshot?.hdfs : saved.hdfs;
  const nodes = saved.nodes.map((node) => readNode(node, live, snapshot));
  const detail = nodes.find(({ node }) => node.id === active);
  return <>
    <PageHeading title={title}>
      <button className="quiet" type="button" onClick={() => setInfrastructure(true)} aria-haspopup="dialog">Hạ tầng <Icon name="external" size={15} /></button>
      <Switch label="Nguồn dữ liệu cụm" value={mode} values={ [['recorded', 'Bản ghi'], ['live', 'Live', !liveEnabled]] } onChange={onMode} />
    </PageHeading>
    {live && (!snapshot?.hdfs || !snapshot?.spark) && <Empty status={state.status}>
      {state.status === 'loading' ? 'Đang kiểm tra cụm…' : state.message || 'Chưa kết nối đủ dịch vụ trên cụm.'}
    </Empty>}
    <div className="cluster-workspace">
      <Topology nodes={nodes} live={live} snapshot={snapshot} selected={selected} onSelect={(id) => {
        setSelected(id);
        setActive(id);
      }} />
      <Storage hdfs={hdfs} live={live} snapshot={snapshot} />
    </div>
    {live && <LiveResources snapshot={snapshot} selected={selected} />}
    {detail && <NodeDrawer detail={detail} live={live} snapshot={snapshot} onClose={() => setActive(null)} />}
    {infrastructure && <Dialog title="Giao diện hạ tầng" onClose={() => setInfrastructure(false)}>
      <p>Mở trên node-1 để truy cập các cổng localhost.</p>
      <div className="infra-links">{[['NameNode', 9870], ['Spark Master', 8080], ['Spark History', 18080], ['YARN ResourceManager', 8088]].map(([name, port]) =>
        <a key={name} href={`http://localhost:${port}`} target="_blank" rel="noreferrer"><span>{name}</span><Icon name="external" size={16} /></a>)}</div>
    </Dialog>}
  </>;
}
