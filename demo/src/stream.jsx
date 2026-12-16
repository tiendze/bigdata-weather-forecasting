import { useEffect, useState } from 'react';
import { archive, channels, fixed, liveEnabled, number, useRead, utc } from './data';
import { Details, Dialog, Empty, Icon, PageHeading, Source, Switch } from './ui';
import { LineChart } from './chart';
import { MenuSelect } from './menu-select';
import { StationMap } from './station-map';
import { stationTitle } from './weather-view';
import recordedUrl from './recorded-stream.json?url';
import './stream.css';

const plotLines = [
  { key: 'actual', name: 'Quan trắc', color: 'var(--stream-observation)', emphasis: true },
  { key: 'forecast', name: 'Dự báo', color: 'var(--stream-forecast)', dashed: true, emphasis: true },
];
const newest = (items) => items.at(-1);
const lead = (row) => (Date.parse(row.target) - Date.parse(row.observation)) / 3_600_000;

function median(values) {
  if (!values.length) return null;
  const sorted = [...values].sort((a, b) => a - b);
  return (sorted[Math.floor((sorted.length - 1) / 2)] + sorted[Math.floor(sorted.length / 2)]) / 2;
}

function StreamPerformance({ points, batches, live, source }) {
  const latest = newest(points);
  const recent = newest(batches);
  const total = batches.length ? batches.reduce((sum, batch) => sum + batch.records, 0) : null;
  const latency = median(points.map((point) => point.latency).filter(Number.isFinite));
  const profile = batches.filter((batch) => Number.isFinite(batch.latency)).map((batch) => ({ at: batch.time, latency: batch.latency }));
  return <>
    <dl className="performance-grid">
      <div><dt>Bản tin Kafka{live ? ' · log gần nhất' : ''}</dt><dd>{number(total)}</dd></div>
      <div><dt>Micro-batch có dữ liệu</dt><dd>{number(batches.filter((batch) => batch.records > 0).length)}</dd></div>
      <div><dt>Tốc độ xử lý · lô gần nhất</dt><dd>{recent ? `${number(recent.rate, 1)} bản tin/s` : 'N/A'}</dd></div>
      <div><dt>p50 độ trễ · trạm đang chọn</dt><dd>{latency == null ? 'N/A' : `${fixed(latency, 2)} s`}</dd></div>
    </dl>
    {profile.length > 0 && <LineChart points={profile} lines={[{ key: 'latency', name: 'p50 theo lô · mọi trạm', color: 'var(--chart-resource)' }]} unit="s" description="Độ trễ trung vị theo micro-batch đã ghi" height={140} />}
    <Details label="Mốc thời gian và event log">
      {latest && <dl className="facts">
        <div><dt>Phát dự báo · mốc đầu vào cuối</dt><dd>{utc(latest.observation)}</dd></div>
        <div><dt>Mốc đích</dt><dd>{utc(latest.target)}</dd></div>
        <div><dt>Gửi Kafka · đồng hồ node-1</dt><dd>{utc(latest.sent)}</dd></div>
        <div><dt>Xử lý · đồng hồ node-1</dt><dd>{utc(latest.processed)}</dd></div>
        <div><dt>Độ trễ xử lý</dt><dd>{Number.isFinite(latest.latency) ? `${fixed(latest.latency, 2)} s` : 'N/A'}</dd></div>
      </dl>}
      <ol className="events">
        {latest && <li><time>{utc(latest.processed)}</time> Dự báo đã xử lý · sink</li>}
        {batches.slice(-3).reverse().map((batch) => <li key={`${batch.id}-${batch.time}`}><time>{utc(batch.time)}</time> Spark progress #{batch.id} · {number(batch.records)} bản tin{batch.durationMs == null ? '' : ` · ${fixed(batch.durationMs / 1000, 2)} s trigger`}</li>)}
      </ol>
      {!latest && !batches.length && <p>Chưa có sự kiện.</p>}
    </Details>
    <Details label="Nguồn dữ liệu">
      <p>Pipeline NOAA Replay → Kafka Producer → topic observations → Spark Structured Streaming → PyTorch → sink dự báo.</p>
      <p>Tổng bản tin và tốc độ xử lý lấy từ numInputRows và processedRowsPerSecond. Độ trễ bằng thời điểm xử lý trừ lúc gửi Kafka.</p>
      {source?.run && <p>Sink <code>{source.run}</code> · {utc(source.recordedAt)}</p>}
      <div className="link-list"><Source path="src/bdwf/streaming/stream_job.py">Pipeline X1</Source>
        <Source path="results/benchmarks/E7/summary.csv">E7a · từng trạm</Source>
        <Source path="results/benchmarks/E7b/summary.csv">E7b · toàn mạng, Main Proposed</Source>
        <Source path="https://www.naturalearthdata.com/about/">Nền bản đồ Natural Earth</Source>
        <Source path="https://www.ncei.noaa.gov/products/global-historical-climatology-network-hourly">Metadata NOAA GHCNh</Source>
        <Source path="http://localhost:8501">Streamlit</Source>
      </div>
    </Details>
  </>;
}

export function Streaming({ title, mode, onMode }) {
  const live = mode === 'historical';
  const [station, setStation] = useState('VMI0000VVNB');
  const [channel, setChannel] = useState('temperature');
  const [speed, setSpeed] = useState(2);
  const [windowSize, setWindowSize] = useState(24);
  const [cursor, setCursor] = useState(8);
  const [playing, setPlaying] = useState(false);
  const [follow, setFollow] = useState(true);
  const [performanceOpen, setPerformanceOpen] = useState(false);
  const [mapTools, setMapTools] = useState(null);
  const request = useRead(`/api/stream?station=${encodeURIComponent(station)}`, { enabled: live && follow, interval: 4500 });
  const recorded = useRead(recordedUrl, { enabled: !live });
  const current = live ? request.data : recorded.data;
  const frames = current?.series[station] ?? [];
  const position = live ? frames.length : Math.min(cursor, frames.length);
  const active = !live && playing && position < frames.length;
  useEffect(() => {
    if (!active) return;
    const timer = setTimeout(() => setCursor(cursor + 1), 920 / speed);
    return () => clearTimeout(timer);
  }, [active, cursor, speed]);
  const visible = frames.slice(0, position);
  const latest = newest(visible);
  const batches = (current?.batches ?? []).filter((batch) => live || latest && batch.id <= latest.batch);
  const [name, unit] = channels[channel];
  const [actual, forecast] = latest?.values[channel] ?? [null, null];
  const error = Number.isFinite(actual) && Number.isFinite(forecast) ? Math.abs(actual - forecast) : null;
  const chart = visible.slice(-windowSize).map((row) => ({ at: row.target, actual: row.values[channel][0], forecast: row.values[channel][1], lead: lead(row) }));
  let status = 'Tạm dừng';
  if (live) {
    if (!follow) status = 'Tạm dừng theo dõi';
    else if (request.status === 'loading') status = 'Đang đọc sink';
    else if (request.status === 'ready' && frames.length) status = 'Đang theo dõi sink';
    else status = 'Chưa có dữ liệu sink';
  } else if (!frames.length) status = 'Chưa có mốc phát';
  else if (active) status = 'Đang phát';
  else if (position === frames.length) status = 'Đã phát hết';
  else if (!position) status = 'Ở đầu bản ghi';
  const running = active || (live && follow && request.status === 'ready' && frames.length > 0);
  const selectedStation = archive.stations.find((item) => item.id === station);
  const horizon = latest ? lead(latest) : NaN;
  const metrics = [
    ['Quan trắc', actual],
    [Number.isFinite(horizon) ? `Dự báo +${number(horizon, 1)} giờ` : 'Dự báo', forecast],
    ['Sai số tuyệt đối', error],
  ];

  function changeStation(id) {
    setStation(id);
    if (!live) { setCursor(8); setPlaying(false); }
  }

  return <>
    <PageHeading title={title}>
      <Switch label="Nguồn dự báo streaming" value={mode} values={ [['recorded', 'Bản ghi'], ['historical', 'Kafka Replay', !liveEnabled]] }
        onChange={(next) => { setPlaying(false); setFollow(true); onMode(next); }} />
      <button type="button" className="quiet stream-technical" onClick={() => setPerformanceOpen(true)} aria-haspopup="dialog">
        <Icon name="radio" size={16} /> Hiệu năng và nhật ký
      </button>
    </PageHeading>
    <section className="stream-playback" aria-label="Điều khiển streaming">
      <header className="stream-playback-header">
        <div className="stream-playback-state">
          <h2>{live ? 'Kafka Replay' : 'Phát lại bản ghi X1'}</h2>
          <span className="stream-state" data-running={running} role="status">{status}</span>
        </div>
        <div className="stream-timestamp">
          <span>Mốc đích</span>
          {latest ? <time dateTime={latest.target}>{utc(latest.target)}</time> : <span>Chưa có dữ liệu</span>}
        </div>
      </header>
      {live ? <div className="stream-transport">
        <button type="button" className="primary" onClick={() => setFollow(!follow)}>
          <Icon name={follow ? 'pause' : 'play'} size={16} />{follow ? 'Dừng theo dõi' : 'Theo dõi tiếp'}
        </button>
        <small>Theo dõi đầu ra Spark. Producer được điều khiển từ terminal.</small>
      </div> : <div className="stream-transport stream-transport-recorded">
        <div className="play-controls">
          <button type="button" className="primary" disabled={!frames.length} onClick={() => { if (position >= frames.length) setCursor(0); setPlaying(!active); }}>
            <Icon name={active ? 'pause' : 'play'} size={16} />{active ? 'Tạm dừng' : 'Phát'}</button>
          <button type="button" className="icon-button" aria-label="Về đầu" title="Về đầu" onClick={() => { setPlaying(false); setCursor(0); }}><Icon name="reset" size={17} /></button>
        </div>
        <label className="timeline">
          <small>Vị trí phát lại</small><small>{position}/{frames.length} mốc</small>
          <input type="range" min="0" max={frames.length || 1} value={position} disabled={!frames.length} aria-label="Vị trí phát lại"
            aria-valuetext={`Mốc ${position} trên ${frames.length}${latest ? ` · ${utc(latest.target)}` : ''}`} style={{ '--played': `${100 * position / (frames.length || 1)}%` }}
            onChange={(event) => { setPlaying(false); setCursor(Number(event.target.value)); }} />
        </label>
        <MenuSelect compact label="Tốc độ phát bản ghi" value={speed} choices={ [[1, '1×'], [2, '2×'], [4, '4×']] } onChange={setSpeed} />
      </div>}
    </section>
    {!current && (!live || follow) && <Empty status={live ? request.status : recorded.status}>{live
      ? request.message || (request.status === 'loading' ? 'Đang đọc sink…' : 'Chưa có cập nhật của trạm này.')
      : recorded.status === 'loading' ? 'Đang đọc bản ghi X1…' : 'Không mở được bản ghi dự báo.'}</Empty>}
    <div className="stream-workspace">
      <div className="stream-brief">
        <div className="stream-fields">
          <MenuSelect searchable label="Trạm quan trắc" value={station} choices={archive.stations.map((item) => [item.id, stationTitle(item)])} onChange={changeStation} />
          <MenuSelect label="Biến khí tượng" value={channel} choices={Object.entries(channels).map(([id, [label]]) => [id, label])} onChange={setChannel} />
        </div>
        <section className="stream-hero" aria-labelledby="stream-station-title">
          <div className="stream-station">
            <h2 id="stream-station-title">{selectedStation ? stationTitle(selectedStation) : station}</h2>
            <small>{station}</small>
          </div>
          <dl className="stream-metrics">
            {metrics.map(([label, value], index) => {
              const display = Number.isFinite(value) ? fixed(value, 1) : null;
              return <div key={index}>
                <dt title={index === 2 ? 'Sai số tính từ giá trị gốc, sau đó làm tròn để hiển thị.' : undefined}>{label}</dt>
                <dd>{display == null ? 'N/A' : <><span key={`${channel}-${display}`} className="stream-value">{display}</span><small>{unit}</small></>}</dd>
              </div>;
            })}
          </dl>
        </section>
        <section className="stream-chart" aria-labelledby="stream-forecast-title">
          <header className="stream-section-header">
            <h2 id="stream-forecast-title">{name} theo mốc đích</h2>
            <MenuSelect compact label="Cửa sổ biểu đồ" value={windowSize} choices={ [[12, '12 mốc'], [24, '24 mốc'], [60, '60 mốc']] } onChange={setWindowSize} />
          </header>
          {chart.length ? <LineChart points={chart} lines={plotLines} unit={unit} description={`${name} quan trắc và dự báo tại cùng mốc đích`}
            height={239} decimals={1} detail={(point) => Number.isFinite(point.lead) ? `Dự báo trước ${number(point.lead, 1)} giờ · mốc đích` : 'Mốc đích'} />
            : <div className="stream-chart-empty"><Empty>{frames.length ? 'Bấm Phát để xem dự báo.' : 'Chưa có dự báo được ghi cho trạm này.'}</Empty></div>}
        </section>
      </div>
      <section className="stream-network" aria-labelledby="stream-map-title">
        <header className="stream-section-header">
          <div><h2 id="stream-map-title">Mạng lưới quan trắc</h2><small>{archive.stations.length} trạm NOAA GHCNh</small></div>
          <div className="stream-map-tools" ref={setMapTools} />
        </header>
        <div className="stream-map-canvas">
          <StationMap selected={station} onSelect={changeStation} available={!live && current ? Object.keys(current.series) : undefined}
            stationName={stationTitle} toolsTarget={mapTools} />
        </div>
      </section>
    </div>
    {performanceOpen && <Dialog drawer title="Hiệu năng và nhật ký" onClose={() => setPerformanceOpen(false)}>
      <StreamPerformance points={visible} batches={batches} live={live} source={current} />
    </Dialog>}
  </>;
}
