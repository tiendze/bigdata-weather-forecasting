import { useEffect, useState } from 'react';
import { createRoot } from 'react-dom/client';
import archive from './archive.json';
import { TemperatureChart } from './temperature-chart.jsx';
import './styles.css';

const views = [
  { id: 'cluster', name: 'Cluster Monitoring', icon: '▦', title: 'Giám sát cụm', summary: 'HDFS, Spark Worker và tài nguyên từng node.' },
  { id: 'batch', name: 'Batch Inference', icon: '▤', title: 'Dự báo theo lô', summary: 'Xem một lượt Spark đọc HDFS, xử lý cửa sổ và ghi dự báo.' },
  { id: 'stream', name: 'Streaming Forecast', icon: '∿', title: 'Dự báo theo luồng', summary: 'Theo dõi nhiệt độ thực tế, dự báo và độ trễ theo từng trạm.' },
];

const repo = 'https://github.com/tiendze/bigdata-weather-forecasting/blob/main';
const format = (value, digits = 0) => new Intl.NumberFormat('vi-VN', { maximumFractionDigits: digits }).format(value);
const timeFormat = new Intl.DateTimeFormat('vi-VN', { timeZone: 'UTC', dateStyle: 'short', timeStyle: 'short' });
const time = (value) => timeFormat.format(new Date(value));

function Badge({ children, tone = 'neutral' }) {
  return <span className={`badge ${tone}`}><span className="dot" />{children}</span>;
}

function Metric({ icon, name, value, detail, tone = 'cyan' }) {
  return <article className="metric panel">
    <span className={`metric-icon ${tone}`} aria-hidden="true">{icon}</span>
    <p>{name}</p><strong>{value}</strong><small>{detail}</small>
  </article>;
}

function Cluster() {
  const [live, setLive] = useState(false);
  const [snapshot, setSnapshot] = useState(null);

  useEffect(() => {
    if (!live) return;
    const controller = new AbortController();
    async function refresh() {
      try {
        const response = await fetch('/api/cluster', { signal: controller.signal });
        if (!response.ok) throw new Error(`HTTP ${response.status}`);
        const result = await response.json();
        if (!controller.signal.aborted) setSnapshot(result);
      } catch {
        if (!controller.signal.aborted) setSnapshot({ hdfs: null, spark: null });
      }
    }
    refresh();
    const timer = setInterval(refresh, 5000);
    return () => { controller.abort(); clearInterval(timer); };
  }, [live]);

  const recorded = archive.cluster;
  const hdfs = live ? snapshot?.hdfs : recorded.hdfs;
  const workers = live ? snapshot?.spark?.workers : recorded.nodes;
  const active = workers?.filter((worker) => worker.state === 'ALIVE') ?? [];
  const capacity = hdfs ? `${format(hdfs.total / 2 ** 40, 2)} TiB` : '—';
  const used = hdfs ? `${format(hdfs.used / 2 ** 20, 1)} MiB` : '—';
  const failed = live && snapshot && (!hdfs || !workers);

  return <>
    <div className="hero">
      <div className="hero-content">
        <Badge tone={live && snapshot && !failed ? 'green' : 'inverse'}>{live ? 'Đọc trực tiếp' : 'Bản ghi đã lưu'}</Badge>
        <h2>Cụm xử lý thời tiết</h2>
        <p>NOAA GHCNh <span>→</span> HDFS <span>→</span> Spark <span>→</span> Dự báo</p>
        <div className="toggle" aria-label="Chế độ dữ liệu">
          <button type="button" aria-pressed={!live} onClick={() => setLive(false)}>Bản ghi</button>
          <button type="button" aria-pressed={live} disabled={!import.meta.env.DEV}
            title={import.meta.env.DEV ? undefined : 'Chạy npm run dev để đọc cụm trực tiếp'}
            onClick={() => { if (!live) setSnapshot(null); setLive(true); }}>Trực tiếp</button>
        </div>
      </div>
      <div className="hero-art" aria-hidden="true"><span /><span /><span /><i>↗</i></div>
    </div>
    {live && <p className="notice" role="status">{!snapshot ? 'Đang đọc NameNode và Spark Master…' : failed
      ? `${!hdfs && !workers ? 'Chưa truy cập được NameNode và Spark Master' : !hdfs ? 'Chưa truy cập được NameNode' : 'Chưa truy cập được Spark Master'} từ máy đang mở demo.`
      : `Cập nhật lúc ${time(snapshot.checkedAt)} UTC. CPU và RAM máy được xem trong chế độ bản ghi.`}</p>}
    <div className="metrics">
      <Metric icon="▦" name="DataNode" value={hdfs?.nodes ?? '—'} detail={live ? 'NameNode · đang hoạt động' : 'NameNode · 20/11/2026'} />
      <Metric icon="▤" name="Spark Worker" value={workers ? active.length : '—'} detail={workers ? `${active.reduce((total, worker) => total + worker.cores, 0)} lõi Spark` : 'Spark Master'} tone="purple" />
      <Metric icon="◫" name="Dung lượng HDFS" value={capacity} detail={hdfs ? `${used} đã dùng bởi HDFS` : 'NameNode'} tone="orange" />
    </div>
    <div className="panels">
      <section className="panel resource-panel">
        <div className="panel-heading"><div><h3>Máy trong cụm</h3><p>{live ? 'Trạng thái đăng ký trên Spark Master' : 'CPU trung bình và RAM đỉnh trong lượt E3 ngày 29/11/2026'}</p></div></div>
        {workers?.length ? <div className="table-scroll"><table>
          <thead><tr><th scope="col">{live ? 'Máy' : 'Node'}</th><th scope="col">Worker</th><th scope="col">Lõi Spark</th>{live ? <th scope="col">RAM Spark</th> : <><th scope="col">CPU TB</th><th scope="col">RAM đỉnh</th></>}</tr></thead>
          <tbody>{workers.map((worker) => <tr key={worker.node ?? worker.host}>
            <th scope="row">{worker.node ?? worker.host.split('.')[0]}</th><td><Badge tone={worker.state === 'ALIVE' ? 'green' : 'neutral'}>{worker.state}</Badge></td><td>{worker.cores}</td>
            {live ? <td>{format(worker.memory / 1024, 1)} GiB</td> : <><td>{format(worker.cpu, 1)}%</td><td>{format(worker.ram, 2)} GB</td></>}
          </tr>)}</tbody>
        </table></div> : <p className="empty">{live && !snapshot ? 'Đang tải…' : 'Chưa có worker để hiển thị.'}</p>}
      </section>
      <aside className="panel links-panel">
        <h3>Kiểm tra hạ tầng</h3>
        <a className="resource-link" href="http://localhost:9870" target="_blank" rel="noreferrer"><span>HDFS NameNode<small>DataNode và dung lượng</small></span><span aria-hidden="true">↗</span></a>
        <a className="resource-link" href="http://localhost:8080" target="_blank" rel="noreferrer"><span>Spark Master<small>Worker và ứng dụng Spark</small></span><span aria-hidden="true">↗</span></a>
        <a className="resource-link" href={`${repo}/results/benchmarks/E3/monitor/20261129T110542Z_a5ccab6.json`} target="_blank" rel="noreferrer"><span>Bản ghi E3<small>Nguồn CPU và RAM</small></span><span aria-hidden="true">↗</span></a>
      </aside>
    </div>
  </>;
}

const batchStages = [
  ['Đọc đầu vào', 'Spark đọc các cửa sổ đã chuẩn bị trên HDFS.'],
  ['Dự báo trên Spark', 'Worker chạy Baseline A trên từng cửa sổ.'],
  ['Ghi kết quả', 'Spark ghi các dự báo và đo số cửa sổ xử lý.'],
];

function Batch() {
  const [selected, setSelected] = useState(0);
  const [phase, setPhase] = useState(0);
  const run = archive.batch[selected];
  const running = phase === 1 || phase === 2;

  useEffect(() => {
    if (!running) return;
    const timer = setTimeout(() => setPhase(phase + 1), phase === 1 ? 950 : 1800);
    return () => clearTimeout(timer);
  }, [running, phase]);

  return <>
    <section className="panel control-panel">
      <div><Badge tone="purple">Phát lại bản ghi E5</Badge><h2>Dự báo theo lô trên Spark</h2><p>Luồng minh họa được rút ngắn. Các chỉ số bên dưới là số đo gốc.</p></div>
      <div className="control-actions">
        <label>Quy mô lượt đo<select value={selected} onChange={(event) => { setSelected(Number(event.target.value)); setPhase(0); }}>
          {archive.batch.map((item, index) => <option key={item.id} value={index}>{format(item.stations)} trạm</option>)}
        </select></label>
        <button type="button" className="primary" disabled={running} onClick={() => setPhase(1)}>{running ? 'Đang phát lại…' : phase === 3 ? 'Phát lại lần nữa' : 'Phát lại job đã lưu'}</button>
      </div>
    </section>
    <div className="metrics">
      <Metric icon="▦" name="Cửa sổ dự báo" value={format(run.windows)} detail={`${format(run.stations)} trạm · ${run.workers.length} worker`} />
      <Metric icon="◷" name="Thời gian xử lý" value={`${format(run.seconds, 1)} s`} detail={`Trung bình ${run.measured} lượt đo`} tone="orange" />
      <Metric icon="↗" name="Thông lượng" value={format(run.throughput)} detail="Cửa sổ dự báo/giây" tone="purple" />
    </div>
    <div className="panels">
      <section className="panel resource-panel">
        <div className="panel-heading"><h3>Luồng chạy của job</h3><span role="status" className="muted">{phase === 3 ? 'Đã phát xong' : running ? 'Đang phát lại' : 'Sẵn sàng phát lại'}</span></div>
        <ol className="stages">
          {batchStages.map(([title, detail], index) => <li key={title} className={phase > index ? 'reached' : ''}>
            <span className="stage-number">{index + 1}</span><div><strong>{title}</strong><p>{detail}</p></div>
          </li>)}
        </ol>
      </section>
      <aside className="panel links-panel">
        <h3>Lượt đo gốc</h3>
        <dl><dt>Checkpoint</dt><dd>{run.model}</dd><dt>Worker</dt><dd>{run.workers.join(' · ')}</dd><dt>Đầu ra</dt><dd><code>{run.output}</code></dd></dl>
        <a className="source" href={`${repo}/results/benchmarks/E5/${run.id}.json`} target="_blank" rel="noreferrer">Xem bản ghi E5 ↗</a>
      </aside>
    </div>
  </>;
}

const stations = Object.keys(archive.stream.series);

function Stream() {
  const [station, setStation] = useState(stations[0]);
  const [cursor, setCursor] = useState(8);
  const [playing, setPlaying] = useState(false);
  const [speed, setSpeed] = useState(1);
  const series = archive.stream.series[station];
  const active = playing && cursor < series.length;

  useEffect(() => {
    if (!active) return;
    const timer = setTimeout(() => setCursor(cursor + 1), 650 / speed);
    return () => clearTimeout(timer);
  }, [active, cursor, speed]);

  const points = series.slice(0, cursor);
  const latest = points.at(-1);
  const temperatures = (value) => value === null ? '—' : `${format(value, 1)} °C`;

  return <>
    <section className="panel control-panel">
      <div><Badge tone="purple">Phát lại bản ghi X1</Badge><h2>Nhiệt độ theo trạm</h2><p>Quan trắc NOAA và dự báo 3 giờ tới từ lượt chạy Baseline A trên node-1.</p></div>
      <div className="control-actions">
        <label>Trạm<select value={station} onChange={(event) => { setStation(event.target.value); setCursor(8); setPlaying(false); }}>
          {stations.map((id) => <option key={id}>{id}</option>)}
        </select></label>
        <label>Tốc độ<select value={speed} onChange={(event) => setSpeed(Number(event.target.value))}>
          {[1, 2, 4].map((value) => <option key={value} value={value}>{value}×</option>)}
        </select></label>
        <button type="button" className="primary" onClick={() => {
          if (cursor >= series.length) setCursor(8);
          setPlaying(!active);
        }}>{active ? 'Tạm dừng' : cursor >= series.length ? 'Phát lại' : 'Phát bản ghi'}</button>
      </div>
    </section>
    <div className="metrics">
      <Metric icon="◉" name="Nhiệt độ quan trắc" value={temperatures(latest.actual)} detail={`${time(latest.utc)} UTC`} />
      <Metric icon="∿" name="Nhiệt độ dự báo" value={temperatures(latest.predicted)} detail="Dự báo trước 3 giờ" tone="purple" />
      <Metric icon="◷" name="Độ trễ đã ghi" value={`${format(latest.latency, 2)} s`} detail={`Micro-batch ${latest.batch}`} tone="orange" />
    </div>
    <section className="panel chart-panel">
      <div className="panel-heading"><div><h3>Nhiệt độ thực tế và dự báo</h3><p>°C · UTC · {station}</p></div><span className="muted">{cursor} / {series.length} mốc</span></div>
      <TemperatureChart points={points} range={series} />
      <div className="chart-footer"><div className="legend"><span>Quan trắc</span><span>Dự báo</span></div>
        <label className="scrubber">Vị trí phát lại<input type="range" min="1" max={series.length} value={cursor} onChange={(event) => { setPlaying(false); setCursor(Number(event.target.value)); }} /></label>
      </div>
    </section>
    <p className="source-note">Lượt {archive.stream.run} nhận {format(archive.stream.inputRows)} bản ghi Kafka, với độ trễ dự báo trung vị {format(archive.stream.latencyMedian, 2)} s. <a className="source" href="http://localhost:8501" target="_blank" rel="noreferrer">Mở Streamlit trên node-1 ↗</a></p>
  </>;
}

function App() {
  const [view, setView] = useState('cluster');
  const current = views.find((item) => item.id === view);

  return <div className="shell">
    <aside className="sidebar">
      <div className="brand"><div className="brand-mark" aria-hidden="true">∿</div><div><strong>BDWF</strong><span>Weather Operations</span></div></div>
      <nav aria-label="Chức năng demo">
        {views.map((item) => <button type="button" key={item.id} aria-current={view === item.id ? 'page' : undefined}
          onClick={() => setView(item.id)}><span aria-hidden="true">{item.icon}</span>{item.name}</button>)}
      </nav>
      <div className="sidebar-footer"><span>IE405</span><small>Demo đồ án</small></div>
    </aside>
    <main>
      <header className="page-heading"><div><h1>{current.title}</h1><p>{current.summary}</p></div><Badge tone="outline">Bản thử</Badge></header>
      <div className="page" hidden={view !== 'cluster'}><Cluster /></div>
      <div className="page" hidden={view !== 'batch'}><Batch /></div>
      <div className="page" hidden={view !== 'stream'}><Stream /></div>
    </main>
  </div>;
}

createRoot(document.getElementById('root')).render(<App />);
