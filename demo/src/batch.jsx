import { useEffect, useState } from 'react';
import { archive, channels, fixed, liveEnabled, modelName, number, repo, useRead, utc } from './data';
import { Dialog, Empty, Icon, PageHeading, Select, Source, Switch } from './ui';
import { LineChart } from './chart';

const runs = archive.batch.spark;
const unique = (items) => [...new Set(items)];
const models = unique(runs.map((run) => run.model)).sort();
const replaySteps = ['Đọc cửa sổ từ HDFS', 'Spark Driver phân phối tác vụ', 'Executor chạy PyTorch', 'Ghi dự báo vào HDFS'];

function BatchFlow({ workers, phase = null, live = false }) {
  const path = (index) => {
    const lane = 14 + (index + .5) * 72 / workers.length;
    return `M0 50 C23 50 26 ${lane} 45 ${lane} M55 ${lane} C74 ${lane} 77 50 100 50`;
  };
  return <section className="batch-visual" data-phase={phase} aria-labelledby="batch-visual-title">
    <header className="section-heading"><h2 id="batch-visual-title">Thực thi phân tán</h2><small>{live ? 'Spark Application' : 'Minh họa lượt ghi E5'}</small></header>
    <div className="batch-diagram">
      <div className="batch-device"><span><Icon name="database" size={24} /></span><strong>HDFS</strong><small>Cửa sổ đầu vào</small></div>
      <div className="batch-hop" aria-hidden="true"><Icon name="arrow" size={17} /></div>
      <div className="batch-device driver"><span><Icon name="spark" size={24} /></span><strong>Spark</strong><small>Driver</small></div>
      <div className="batch-lanes">
        <svg viewBox="0 0 100 100" preserveAspectRatio="none" aria-hidden="true">
          {workers.map((worker, i) => <path key={worker.id} d={path(i)} vectorEffect="non-scaling-stroke" />)}
        </svg>
        <div className="batch-workers" style={{ '--workers': Math.max(1, workers.length) }} aria-label={live ? 'Executor từ Spark' : 'Các node xử lý song song'}>
          {workers.map((worker) => <div key={worker.id}><Icon name="cpu" size={18} /><strong>{worker.id}</strong></div>)}
          {!workers.length && <small>Chưa có executor</small>}
        </div>
      </div>
      <div className="batch-device output"><span><Icon name="chart" size={24} /></span><strong>Dự báo</strong><small>Parquet · HDFS</small></div>
    </div>
    <div className="batch-technology" aria-live="polite">{phase === null ? 'Spark Executors · PyTorch' : replaySteps[phase]}</div>
  </section>;
}

function RecordedBatch({ selected, onSelect }) {
  const [replay, setReplay] = useState({ run: null, value: 0, started: null });
  const [dialog, setDialog] = useState(null);
  const choices = runs.filter((run) => run.model === selected.model && run.stations === selected.stations).sort((a, b) => a.nodeCount - b.nodeCount);
  const selectedReplay = replay.run === selected.id ? replay : { value: 0, started: null };
  const playing = selectedReplay.started !== null;
  const reference = selected.workload && archive.batch.single.find((run) => run.model === selected.model && run.workload === selected.workload);
  const peak = Math.max(...choices.map((run) => run.throughput), reference?.throughput ?? 0);
  const phase = playing ? Math.min(Math.floor(selectedReplay.value * replaySteps.length), replaySteps.length - 1) : null;
  const output = useRead(`/api/batch-output?run=${encodeURIComponent(selected.id)}`, { enabled: liveEnabled });
  const series = output.data?.series ?? {};
  const previewStation = Object.keys(series).sort()[0];
  const previewOrigin = Object.keys(series[previewStation] ?? {}).sort().at(-1);
  const preview = predictionSeries(series[previewStation]?.[previewOrigin], 'temperature');

  useEffect(() => {
    if (!playing) return;
    const started = selectedReplay.started;
    const timer = setInterval(() => {
      const value = Math.min(1, (performance.now() - started) / 7000);
      setReplay({ run: selected.id, value, started: value >= 1 ? null : started });
    }, 70);
    return () => clearInterval(timer);
  }, [playing, selected.id, selectedReplay.started]);

  function selectRun(run) {
    setReplay({ run: null, value: 0, started: null });
    onSelect(run);
  }

  return <>
    <section className="batch-controls" aria-label="Cấu hình lượt đo E5">
      <div className="fields">
        <Select label="Mô hình" value={selected.model} choices={models.map((model) => [model, modelName(model)])}
          onChange={(model) => selectRun(runs.find((run) => run.model === model && run.stations === selected.stations && run.nodeCount === selected.nodeCount) ?? runs.find((run) => run.model === model))} />
        <Select label="Quy mô toàn cầu" value={selected.stations}
          choices={unique(runs.filter((run) => run.model === selected.model).map((run) => run.stations)).sort((a, b) => a - b).map((size) => [size, `${number(size)} trạm`])}
          onChange={(size) => selectRun(runs.find((run) => run.model === selected.model && run.stations === Number(size) && run.nodeCount === selected.nodeCount) ?? runs.find((run) => run.model === selected.model && run.stations === Number(size)))} />
        <Select label="Số node" value={selected.nodeCount} choices={choices.map((run) => [run.nodeCount, `${run.nodeCount} node`])}
          onChange={(count) => selectRun(choices.find((run) => run.nodeCount === Number(count)))} />
      </div>
      <button type="button" className="primary" disabled={playing} onClick={() => setReplay({ run: selected.id, value: 0, started: performance.now() })}>
        <Icon name="play" size={16} />{playing ? 'Đang phát lại' : selectedReplay.value === 1 ? 'Phát lại từ đầu' : 'Phát bản ghi'}
      </button>
      <div className="replay-position">
        <span>{selectedReplay.value === 1 ? 'Đã phát xong' : 'Minh họa · 7 giây'}</span>
        <progress value={selectedReplay.value} max="1" aria-label="Vị trí phát bản ghi" />
      </div>
    </section>
    <div className="batch-layout">
      <BatchFlow workers={selected.workers} phase={phase} />
      <section className="batch-comparison" aria-labelledby="comparison-title">
        <header className="section-heading"><div><h2 id="comparison-title">Thông lượng theo số node</h2><small>Cửa sổ/giây</small></div></header>
        <div className="bar-chart">{choices.map((run) => <button type="button" key={run.id} aria-pressed={run.id === selected.id} onClick={() => selectRun(run)}>
          <span>{run.nodeCount} node</span><i><b style={{ width: `${run.throughput / peak * 100}%` }} /></i><strong>{number(run.throughput)}</strong>
        </button>)}
          {reference && <div className="reference-bar" title="Cùng checkpoint và bộ cửa sổ. Một tiến trình đọc và ghi Parquet cục bộ. Spark đọc và ghi trên HDFS.">
            <span>1 tiến trình</span><i><b style={{ width: `${reference.throughput / peak * 100}%` }} /></i><strong>{number(reference.throughput)}</strong>
          </div>}
        </div>
        {preview.points.some((point) => Number.isFinite(point.forecast)) && <div className="batch-preview">
          <small>Nhiệt độ dự báo · {previewStation}</small>
          <LineChart points={preview.points} lines={[{ key: 'forecast', name: 'Dự báo', color: 'var(--chart-forecast)' }]}
            unit={preview.unit} description={`Mẫu nhiệt độ dự báo tại ${previewStation}`} height={114} showLegend={false} />
        </div>}
      </section>
    </div>
    <dl className="batch-stats">
      <div><dt>Cửa sổ dự báo</dt><dd>{number(selected.windows)}</dd></div>
      <div><dt>Thời gian xử lý</dt><dd>{fixed(selected.meanSeconds, 1)} <small>giây</small></dd></div>
      <div><dt>Thông lượng</dt><dd>{number(selected.throughput)} <small>cửa sổ/giây</small></dd></div>
      <div className="batch-links"><button type="button" className="quiet" onClick={() => setDialog('run')} aria-haspopup="dialog">Chi tiết lượt chạy <Icon name="chevron" size={15} /></button>
        <button type="button" className="quiet" onClick={() => setDialog('prediction')} aria-haspopup="dialog">Xem mẫu đầu ra <Icon name="chevron" size={15} /></button></div>
    </dl>
    {dialog === 'run' && <Dialog drawer title="Chi tiết lượt đo E5" onClose={() => setDialog(null)}>
      <p>Trạm được chọn theo độ phủ từ tập toàn cầu. Checkpoint A/B dự báo từng trạm.</p>
      <dl className="facts">
        <div><dt>Checkpoint</dt><dd>{selected.model}</dd></div>
        <div><dt>Look-back</dt><dd>{selected.lookback} mốc</dd></div>
        <div><dt>Horizon</dt><dd>{selected.horizon} mốc</dd></div>
        <div><dt>Batch size</dt><dd>{selected.batch}</dd></div>
        <div><dt>Partition đầu vào</dt><dd>{number(selected.partitions)}</dd></div>
        <div><dt>Ứng dụng Spark</dt><dd>{selected.app}</dd></div>
        <div><dt>Thời gian</dt><dd>TB {selected.measured} lượt · replay gốc {fixed(selected.replay.seconds)} s</dd></div>
        {reference && <div><dt>So với một tiến trình</dt><dd>{fixed(selected.throughput / reference.throughput)}× · {number(reference.throughput)} cửa sổ/s</dd></div>}
      </dl>
      <p>Đầu vào <code>{selected.input}</code><br />Đầu ra <code>{selected.output}</code></p>
      {selected.workers.length > 0 && <table><caption>Tổng cấp ứng dụng Spark</caption><thead><tr><th>Node</th><th>Hostname</th><th>Executor</th><th>Task</th></tr></thead><tbody>
        {selected.workers.map((worker) => <tr key={worker.id}><th scope="row">{worker.id}</th><td>{worker.host}</td><td>{number(worker.executors)}</td><td>{number(worker.tasks)}</td></tr>)}
      </tbody></table>}
      <div className="link-list"><Source at={selected.at} path={`results/benchmarks/E5/${selected.id}`}>Bản ghi E5</Source>
        <Source path="results/benchmarks/E5/summary.csv">Bảng E5</Source>
        {reference && <Source at={reference.at} path={`results/benchmarks/E5/${reference.id}`}>Tham chiếu một tiến trình</Source>}
        {selected.historyAt && <Source at={selected.historyAt} path={`results/benchmarks/E5/history/${selected.app}.json`}>Spark History</Source>}
      </div>
    </Dialog>}
    {dialog === 'prediction' && <Dialog drawer title="Đầu ra dự báo" onClose={() => setDialog(null)}><PredictionOutput key={selected.id} selected={selected} data={output} /></Dialog>}
  </>;
}

function predictionSeries(forecast, channel) {
  const unit = forecast?.physical.includes(channel) ? channels[channel][1] : 'z-score';
  const points = forecast?.steps.map((step) => ({ at: step.target, forecast: step.values[channel] })) ?? [];
  return { unit, points };
}

function PredictionOutput({ selected, data }) {
  const series = data.data?.series ?? {};
  const stations = Object.keys(series).sort();
  const [chosen, setChosen] = useState('');
  const [issued, setIssued] = useState('');
  const [channel, setChannel] = useState('temperature');
  const station = stations.includes(chosen) ? chosen : stations[0];
  const dates = Object.keys(series[station] ?? {}).sort();
  const origin = dates.includes(issued) ? issued : dates[0];
  const { unit, points } = predictionSeries(series[station]?.[origin], channel);
  return <>
    <p>HDFS <code>{selected.output}</code></p>
    {points.length ? <div className="prediction-output">
      <div className="fields"><Select label="Trạm" value={station} choices={stations.map((id) => [id, id])} onChange={setChosen} />
        <Select label="Phát dự báo" value={origin} choices={dates.map((time) => [time, utc(time)])} onChange={setIssued} />
        <Select label="Biến" value={channel} choices={Object.entries(channels).map(([id, [name]]) => [id, name])} onChange={setChannel} /></div>
      <LineChart points={points} lines={[{ key: 'forecast', name: 'Dự báo', color: 'var(--chart-forecast)' }]} unit={unit} description="Dự báo theo horizon của cửa sổ batch đã chọn" height={190} />
      <table><thead><tr><th scope="col">Mốc đích</th><th scope="col">Dự báo ({unit})</th></tr></thead><tbody>{points.map((point) => <tr key={point.at}><td>{utc(point.at)}</td><td>{fixed(point.forecast, 3)}</td></tr>)}</tbody></table>
    </div> : <Empty status={data.status}>{data.status === 'loading' ? 'Đọc mẫu Parquet…' : data.message || 'Chưa có bản sao Parquet cho lượt E5 này.'}</Empty>}
  </>;
}

function LiveBatch() {
  const [opened, setOpened] = useState(false);
  const read = useRead('/api/spark', { interval: 3500 });
  const live = read.data;
  const app = live?.app;
  return <>
    <div className="live-status">
      {app ? <><strong>{app.completed ? 'Spark đã kết thúc' : 'Đang theo dõi Spark'}</strong>
        <button type="button" className="quiet" onClick={() => setOpened(true)} aria-haspopup="dialog">Chi tiết lượt chạy <Icon name="chevron" size={15} /></button></> :
        <Empty status={read.status}>{read.message || (read.status === 'loading' ? 'Đọc Spark REST API…' : 'Chưa kết nối ứng dụng Spark.')}</Empty>}
      <a className="quiet" href={`${repo}docs/superpowers/plans/2026-10-26-phase-06-distributed-inference.md`} target="_blank" rel="noreferrer">Chạy Spark từ terminal <Icon name="external" size={15} /></a>
    </div>
    <BatchFlow live workers={(live?.executors ?? []).map((executor) => ({ id: `Executor ${executor.id}` }))} />
    {opened && app && <Dialog drawer title="Spark Application UI" onClose={() => setOpened(false)}>
      <dl className="facts"><div><dt>App</dt><dd>{app.id}</dd></div><div><dt>Tên</dt><dd>{app.name}</dd></div><div><dt>Cập nhật</dt><dd>{utc(live.checkedAt)}</dd></div></dl>
      <table><thead><tr><th>Job ID</th><th>Trạng thái</th><th>Task xong</th><th>Đang chạy</th><th>Tổng task</th></tr></thead>
        <tbody>{(live.jobs ?? []).map((job) => <tr key={job.jobId}><th scope="row">{job.jobId}</th><td>{job.status}</td>
          <td>{number(job.numCompletedTasks)}{job.numTasks > 0 && Number.isFinite(job.numCompletedTasks) && <progress className="job-progress" value={job.numCompletedTasks} max={job.numTasks} aria-label={`Tiến độ task job ${job.jobId}`} />}</td>
          <td>{number(job.numActiveTasks)}</td><td>{number(job.numTasks)}</td></tr>)}</tbody></table>
      {live.stages?.length > 0 && <ul className="stage-list">{live.stages.map((stage) => <li key={`${stage.stageId}-${stage.attemptId}`}><b>Stage {stage.stageId}</b> {stage.name} · {number(stage.numCompleteTasks)}/{number(stage.numTasks)} task</li>)}</ul>}
      {live.executors?.length > 0 && <table><caption>Executor đang theo dõi</caption><thead><tr><th>ID</th><th>Host</th><th>Task hoàn tất</th></tr></thead><tbody>
        {live.executors.map((executor) => <tr key={executor.id}><th scope="row">{executor.id}</th><td>{executor.hostPort}</td><td>{number(executor.completedTasks)}</td></tr>)}
      </tbody></table>}
      <a href={live.ui} target="_blank" rel="noreferrer">Mở Spark Application UI ↗</a>
    </Dialog>}
  </>;
}

export function Batch({ title, mode, onMode }) {
  const [selected, setSelected] = useState(() => runs.find((run) => run.model === 'A_h8_l96' && run.stations === 100 && run.nodeCount === 3));
  return <>
    <PageHeading title={title}>
      <Switch label="Chế độ dự báo batch" value={mode} values={ [['recorded', 'Bản ghi'], ['live', 'Theo dõi live', !liveEnabled]] } onChange={onMode} />
    </PageHeading>
    {mode === 'live' ? <LiveBatch /> : <RecordedBatch selected={selected} onSelect={setSelected} />}
  </>;
}
