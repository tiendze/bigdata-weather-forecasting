import { useEffect, useId, useRef, useState } from 'react';
import { archive, channels, fixed, liveEnabled, useRead } from './data';
import { LineChart } from './chart';
import { MenuSelect } from './menu-select';
import { Details, Dialog, Empty, Icon, Select, Switch } from './ui';
import { WeatherMap } from './weather-map';
import { caseScores, forecastConnections, forecastDate, forecastDays, forecastMapFrame, forecastSummary, forecastTick, forecastTime, hour,
  parseForecastDate, resultForStation, stationTitle, valuePosition } from './weather-view';
import forecastArrow from './assets/weather/arrow.svg';
import './weather.css';

const variants = { A: 'Baseline A', B: 'Baseline B' };
const modelRoles = ['A', 'B', 'P-V1', 'P-V2', 'P-V3', 'P-V4', 'P-V5'];
const label = (role) => variants[role] ?? role;
const variables = { ...channels, wind_dir_sin: ['Hướng gió (sin)', '1'], wind_dir_cos: ['Hướng gió (cos)', '1'] };
const weatherTabs = [
  ['temperature', 'Nhiệt độ', 'thermometer'], ['relative_humidity', 'Độ ẩm', 'droplet'],
  ['pressure', 'Áp suất', 'gauge'], ['wind_speed', 'Gió', 'wind'],
];
const mapVariables = { ...variables, ...Object.fromEntries(weatherTabs.map(([id, title]) => [id, [title, variables[id][1]]])) };
const demoDate = '2024-01-06';

async function post(path, payload, signal) {
  let response, data;
  try {
    response = await fetch(`/api/weather/${path}`, {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(payload), signal,
    });
    data = await response.json();
  } catch {
    throw new Error('Không nhận được phản hồi từ API dự báo. Kiểm tra tiến trình Vite.');
  }
  if (!response.ok) throw new Error(data.message || 'API dự báo chưa sẵn sàng.');
  return data;
}

function diagnostics(result, variable, receivedAt) {
  const lastObservation = result.lastObserved?.[variable] ?? result.history.findLast(({ values }) => Number.isFinite(values[variable]))?.at;
  return [['Nguồn dữ liệu', `Feature dataset cục bộ · ${result.source.path}`], ['Commit tập xuất', result.source.commit],
    ['Backend', result.backend], ['Thiết bị', result.device], ['Trình duyệt nhận kết quả', forecastTime(receivedAt)], ['Phát mô phỏng', forecastTime(result.issued)],
    ['Mốc lưới cuối của đầu vào', forecastTime(result.gridAt)], [`Mốc quan trắc cuối · ${variables[variable][0]}`, forecastTime(lastObservation)],
    ['Look-back', `${result.lookback} mốc · 12 ngày`],
    ['Horizon', `${result.horizon} mốc · ${result.horizon / 8} ngày`], ['Tổng thời gian xử lý', `${fixed(result.wallMs, 1)} ms`]];
}

function ForecastDetails({ result, variable, receivedAt, onClose }) {
  return <Dialog title="Chi tiết dự báo" drawer onClose={onClose}>
    <dl className="facts">{diagnostics(result, variable, receivedAt).map(([name, value]) => <div key={name}><dt>{name}</dt><dd>{value}</dd></div>)}</dl>
    {result.predictions.map((model) => <section key={model.role} className="weather-details-model">
      <h3>{label(model.role)}</h3>
      <dl className="facts">
        <div><dt>Checkpoint ID</dt><dd><code>{model.checkpoint}</code></dd></div>
        <div><dt>Input shape</dt><dd>{model.inputShape.join(' × ')}</dd></div>
        <div><dt>Output shape</dt><dd>{model.outputShape.join(' × ')}</dd></div>
        <div><dt>Trạm đầu vào</dt><dd>{model.inputStations}</dd></div>
        <div><dt>Forward</dt><dd>{fixed(model.forwardMs, 2)} ms</dd></div>
        <div><dt>Nạp checkpoint / tra cache</dt><dd>{fixed(model.loadMs, 2)} ms</dd></div>
        <div><dt>Ô nội suy bị loại tại mốc phát</dt><dd>{model.cutoffCells}</dd></div>
      </dl>
    </section>)}
    <p>Giờ phát mô phỏng là mốc lưới cuối cộng 30 phút để đủ dung sai ghép quan trắc. Bản xuất lưu các mốc lưới. Mô hình nhận 96 mốc và biểu đồ hiển thị 12 mốc cuối.</p>
    <p>Đầu vào loại các ô nội suy có điểm neo bên phải sau mốc lưới cuối. Thống kê chuẩn hóa lấy từ tập train. Quan trắc tương lai chỉ được đọc khi bật kiểm chứng.</p>
  </Dialog>;
}

function DateField({ value, date, min, max, onChange, disabled }) {
  const id = useId();
  const calendar = useRef(null);
  const input = useRef(null);
  function showCalendar() {
    try {
      if (calendar.current.showPicker) {
        calendar.current.showPicker();
        return;
      }
    } catch {
      // Embedded browsers can restrict the native picker. The date stays editable.
    }
    input.current.focus();
  }
  return <div className="field">
    <label htmlFor={id}>Ngày phát · UTC</label>
    <div className="weather-date-field">
      <input ref={input} id={id} type="text" value={value} placeholder="dd/mm/yyyy" autoComplete="off" maxLength={10} required
        aria-invalid={!disabled && value.length === 10 && !date} onChange={(event) => onChange(event.target.value)} disabled={disabled} />
      <button type="button" aria-label="Mở lịch chọn ngày phát" title="Mở lịch chọn ngày phát" disabled={disabled}
        onClick={showCalendar}><Icon name="calendar" size={16} /></button>
      <input className="weather-native-calendar" ref={calendar} type="date" value={date || ''} min={min} max={max} tabIndex={-1} aria-hidden="true"
        onChange={(event) => { if (event.target.value) onChange(forecastDate(event.target.value)); }} disabled={disabled} />
    </div>
  </div>;
}

function VariableTabs({ available, value, onChange }) {
  const extra = Object.entries(variables).filter(([id]) => available.includes(id) && !weatherTabs.some(([key]) => key === id));
  return <div className="weather-variables" role="group" aria-label="Biến khí tượng">
    {weatherTabs.filter(([id]) => available.includes(id)).map(([id, title, icon]) => <button key={id}
      type="button" aria-pressed={id === value} onClick={() => onChange(id)}><Icon name={icon} size={17} />{title}</button>)}
    {extra.length > 0 && <MenuSelect compact label="Biến khác" placeholder="Thêm" value={extra.some(([id]) => id === value) ? value : ''}
      choices={extra.map(([id, [name]]) => [id, name])} onChange={onChange} />}
  </div>;
}

function ComparisonPicker({ choices, value, horizonDays, onChange }) {
  const id = useId();
  const root = useRef(null);
  const trigger = useRef(null);
  const currentChoice = useRef(null);
  const [open, setOpen] = useState(false);
  const orderedChoices = [...choices].sort((a, b) => Number(a.disabled) - Number(b.disabled));

  useEffect(() => {
    if (!open) return;
    currentChoice.current?.focus();
    const dismiss = (event) => {
      if (!root.current?.contains(event.target)) setOpen(false);
    };
    document.addEventListener('pointerdown', dismiss);
    return () => document.removeEventListener('pointerdown', dismiss);
  }, [open]);

  function close() {
    setOpen(false);
    trigger.current.focus();
  }

  function choose(role) {
    onChange(role);
    close();
  }

  return <div className="weather-compare" ref={root}
    onBlur={(event) => {
      if (event.relatedTarget && !event.currentTarget.contains(event.relatedTarget)) setOpen(false);
    }}
    onKeyDown={(event) => {
      if (open && event.key === 'Escape') {
        event.preventDefault();
        close();
      }
    }}>
    <button type="button" ref={trigger} className="weather-compare-trigger" aria-expanded={open} aria-controls={open ? id : undefined}
      onClick={() => setOpen(!open)}>
      {value ? `Đối chiếu: ${label(value)}` : 'So sánh mô hình'} <Icon name="chevron" size={14} />
    </button>
    {open && <div className="weather-compare-panel" id={id} role="group" aria-labelledby={`${id}-title`}>
      <header><strong id={`${id}-title`}>Mô hình đối chiếu</strong>
        <small>{horizonDays} ngày · Áp dụng khi tạo dự báo</small></header>
      <ul className="weather-compare-options">
        {[{ role: '', disabled: false }, ...orderedChoices].map(({ role, disabled }) => (
          <li key={role}><button type="button" disabled={disabled} aria-pressed={value === role}
            ref={value === role ? currentChoice : undefined} onClick={() => choose(role)}>
            <span className="weather-compare-state" aria-hidden="true" />
            <span><b>{role ? label(role) : 'Tắt so sánh'}</b>
              {disabled && <small>Chưa có checkpoint cho khoảng {horizonDays} ngày</small>}</span>
          </button></li>
        ))}
      </ul>
    </div>}
  </div>;
}

function ForecastSummary({ model, station, targetIndex, days, selected, onSelect, stepHours, comparing, readings }) {
  const target = model.points[targetIndex] ?? model.points[0];
  const temperature = target?.values.temperature;
  const { high, low, humidity, wind } = forecastSummary(model.points);
  const rangePadding = Number.isFinite(high) && Number.isFinite(low) ? (high - low) * .22 : 0;
  const pointsPerDay = 24 / stepHours;
  const summary = [
    ['Cao nhất', high, '°C'], ['Thấp nhất', low, '°C'],
    ['Độ ẩm TB', humidity, '%'], ['Gió TB', wind, ' m/s'],
  ];
  return <section className="weather-summary" aria-label="Tổng quan khoảng dự báo">
    <div className="weather-hero">
      <div className="weather-hero-station">
        <small className="weather-eyebrow">{station ? `NOAA / ${station.name} / ${station.id}` : 'NOAA'}</small>
        <h2>{station ? stationTitle(station) : 'Trạm quan trắc'}{station?.id === 'VMI0000VVNB' && ', Hà Nội'}</h2>
        <p className="weather-temperature">{fixed(temperature, 1)}{Number.isFinite(temperature) && <small>°C</small>}</p>
        <small>{targetIndex === 0 ? 'Mốc đầu' : 'Mốc đích'} · {forecastTime(target?.at)}{comparing && ` · ${label(model.role)}`}</small>
      </div>
      <dl className="weather-summary-metrics">
        {summary.map(([title, value, unit]) => <div key={title}>
          <dt>{title}</dt><dd>{fixed(value, 1)}{Number.isFinite(value) && <small>{unit}</small>}</dd>
        </div>)}
      </dl>
    </div>
    <header className="weather-section-heading"><h2>Dự báo từng ngày</h2><small>Mốc {stepHours} giờ · UTC</small></header>
    <div className="weather-day-strip" role="group" aria-label="Dự báo từng ngày UTC">
      {days.map((day) => {
        const date = forecastDate(day.date);
        const weekday = new Date(day.date).getUTCDay();
        const dayName = weekday === 0 ? 'Chủ nhật' : `Thứ ${weekday + 1}`;
        const name = `${dayName}, ${date} UTC, cao ${fixed(day.high, 1)}, thấp ${fixed(day.low, 1)} độ C, ${day.count}/${pointsPerDay} mốc`;
        const lower = valuePosition(day.low, low - rangePadding, high + rangePadding);
        const upper = valuePosition(day.high, low - rangePadding, high + rangePadding);
        return <button key={day.date} type="button" className="weather-day" aria-label={name} aria-pressed={selected?.date === day.date}
          title={name} onClick={() => { if (selected?.date !== day.date) onSelect(day.slots[0].index); }}>
          <span className="weather-day-date"><b>{dayName}</b><time dateTime={day.date} title={date}>{date.slice(0, 5)}</time></span>
          <span className="weather-day-low">{Number.isFinite(day.low) ? `${fixed(day.low, 1)}°` : '—'}</span>
          <span className="weather-temp-bar" aria-hidden="true">{day.count > 0 && <i style={{ insetInlineStart: `${lower * 100}%`, width: `${(upper - lower) * 100}%` }} />}</span>
          <strong className="weather-day-high">{Number.isFinite(day.high) ? `${fixed(day.high, 1)}°` : '—'}</strong>
          <small>{day.count}/{pointsPerDay} mốc</small>
        </button>;
      })}
    </div>
    {selected && <HourlyForecast day={selected} targetIndex={targetIndex} total={model.points.length}
      onSelect={onSelect} readings={readings} />}
  </section>;
}

function HourlyForecast({ day, targetIndex, total, onSelect, readings }) {
  const strip = useRef(null);
  const active = useRef(null);
  const id = useId();
  useEffect(() => {
    const rail = strip.current;
    const slot = active.current;
    if (!rail || !slot) return;
    const railBounds = rail.getBoundingClientRect();
    const slotBounds = slot.getBoundingClientRect();
    if (slotBounds.left < railBounds.left) rail.scrollLeft += slotBounds.left - railBounds.left - 4;
    if (slotBounds.right > railBounds.right) rail.scrollLeft += slotBounds.right - railBounds.right + 4;
  }, [targetIndex, day.date]);

  return <section className="weather-hourly" aria-labelledby={id}>
    <header className="weather-hourly-head">
      <div><h3 id={id}>Dự báo theo giờ</h3><span>{day.weekday} · {forecastDate(day.date).slice(0, 5)} · UTC</span></div>
      <div className="weather-hour-controls" role="group" aria-label="Điều hướng mốc dự báo">
        <button type="button" className="icon-button" aria-label="Mốc trước" disabled={targetIndex <= 0}
          onClick={() => onSelect(targetIndex - 1)}><Icon name="chevron" size={15} /></button>
        <button type="button" className="icon-button" aria-label="Mốc sau" disabled={targetIndex >= total - 1}
          onClick={() => onSelect(targetIndex + 1)}><Icon name="chevron" size={15} /></button>
      </div>
    </header>
    <div ref={strip} className="weather-hour-strip" role="group" aria-label="Các mốc dự báo trong ngày">
      {day.slots.map(({ index, point: { at, values } }) => {
        const selected = index === targetIndex;
        return <button key={at} type="button" className="weather-hour" aria-pressed={selected}
          ref={selected ? active : undefined} onClick={() => onSelect(index)}>
          <time dateTime={at}>{at.slice(11, 16)}</time>
          <strong>{Number.isFinite(values.temperature) ? `${fixed(values.temperature, 1)}°` : '—'}</strong>
          <span>Ẩm {Number.isFinite(values.relative_humidity) ? `${fixed(values.relative_humidity, 0)}%` : '—'}</span>
          <span>Gió {Number.isFinite(values.wind_speed) ? `${fixed(values.wind_speed, 1)} m/s` : '—'}</span>
        </button>;
      })}
    </div>
    {readings.length > 0 && <dl className="weather-hour-readings">
      {readings.map(({ key, name, value, unit }) => <div key={key}><dt>{name}</dt>
        <dd>{Number.isFinite(value) ? `${fixed(value)} ${unit}` : '—'}</dd></div>)}
    </dl>}
  </section>;
}

function Evaluation({ future, predictions, unit, dayOnly }) {
  const id = useId();
  return <section className="weather-case-scores" aria-labelledby={id}>
    <header>
      <h3 id={id}>Kiểm chứng dự báo</h3>
      <small>{dayOnly ? 'Ngày đã chọn' : 'Toàn khoảng dự báo'} · {future.length} mốc</small>
    </header>
    <p className="weather-case-window">{forecastTime(future[0]?.at)} → {forecastTime(future.at(-1)?.at)}</p>
    <table aria-labelledby={id}>
      <thead><tr><th scope="col">Mô hình</th><th scope="col">MAE · {unit}</th><th scope="col">RMSE · {unit}</th><th scope="col">Mốc hợp lệ</th></tr></thead>
      <tbody>{predictions.map(({ role }, index) => {
        const { count, mae, rmse } = caseScores(future, role);
        return <tr key={role}><th scope="row"><span className="weather-case-model" data-peer={index > 0}>
          <i aria-hidden="true" />{label(role)}</span></th>
          <td>{count ? fixed(mae) : '—'}</td><td>{count ? fixed(rmse) : '—'}</td>
          <td><b>{count}</b><small> / {future.length}</small></td></tr>;
      })}</tbody>
    </table>
  </section>;
}

function ForecastPlot({ result, station, targetIndex, onTarget, variable, available, onVariable, stepHours, verify, onVerify, onDetails, referenceAt }) {
  const [scope, setScope] = useState('all');
  const [name, unit] = variables[variable];
  const [primary] = result.predictions;
  const days = forecastDays(primary.points);
  const selectedDay = days.find((day) => day.date === primary.points[targetIndex]?.at.slice(0, 10));
  const dayOnly = scope === 'day' && Boolean(selectedDay);
  const actual = new Map((verify?.actual ?? []).map((point) => [point.at, point.values[variable]]));
  const history = result.history.slice(-12).map((point) => ({ at: point.at, history: point.values[variable] }));
  const lastHistoryIndex = history.findLastIndex((point) => Number.isFinite(point.history));
  const lines = [
    { key: 'history', name: 'Lịch sử', color: 'var(--weather-line-history)', boundaryIndex: lastHistoryIndex },
    ...result.predictions.map((model, index) => ({ key: model.role, name: label(model.role),
      boundaryIndex: history.length,
      color: index === 0 ? 'var(--weather-line-primary)' : 'var(--weather-line-peer)',
      legendRole: index === 0 ? 'Chính' : 'Đối chiếu', pattern: index > 0 ? 'dashed' : undefined, emphasis: index === 0 })),
  ];
  if (verify?.actual) lines.push({ key: 'actual', name: 'Quan trắc thực tế', color: 'var(--weather-line-actual)', pattern: 'dotted' });
  const predictionsByTime = result.predictions.map(({ role, points }) => [
    role, new Map(points.map(({ at, values }) => [Date.parse(at), values[variable]])),
  ]);
  const future = primary.points.map((point) => ({
    at: point.at, actual: actual.get(point.at),
    ...Object.fromEntries(predictionsByTime.map(([role, values]) => [role, values.get(Date.parse(point.at))])),
  }));
  const selectedPoint = future[targetIndex];
  const showReadings = variable !== 'temperature' || result.predictions.length > 1 || Boolean(verify?.actual);
  const readings = showReadings && selectedPoint ? lines.filter(({ key }) => key !== 'history')
    .map(({ key, name: series }) => ({ key, name: `${series} · ${name.toLocaleLowerCase('vi')}`, unit, value: selectedPoint[key] })) : [];
  const chartHistory = dayOnly ? [] : history;
  const chartFuture = dayOnly ? selectedDay.slots.map(({ index }) => future[index]) : future;
  const chartLines = dayOnly ? lines.filter(({ key }) => key !== 'history').map((line) => ({ ...line, boundaryIndex: 0 })) : lines;
  const connections = forecastConnections(chartHistory, chartFuture, result.predictions.map(({ role }) => role), stepHours);
  const lastHistoryAt = history[lastHistoryIndex]?.at;
  function lead({ at }) {
    if (at === lastHistoryAt) return 'Mốc lịch sử hợp lệ cuối cùng';
    const minutes = (Date.parse(at) - Date.parse(result.issued)) / 60000;
    if (minutes <= 0) return 'Trước giờ phát mô phỏng';
    const remainder = minutes % 60;
    const first = at === future[0]?.at ? 'Mốc dự báo đầu tiên · ' : '';
    return `${first}Sau giờ phát ${Math.floor(minutes / 60)} giờ${remainder ? ` ${remainder} phút` : ''}`;
  }
  return <>
    <ForecastSummary model={primary} station={station} targetIndex={targetIndex} days={days} selected={selectedDay}
      onSelect={onTarget} stepHours={stepHours} comparing={result.predictions.length > 1} readings={readings} />
    <div className="weather-analysis">
      <header className="weather-section-heading"><h2>Diễn biến {name.toLocaleLowerCase('vi')}</h2>
        <Switch label="Phạm vi biểu đồ" value={scope} values={ [['all', 'Toàn khoảng'], ['day', 'Ngày đã chọn', !selectedDay]] } onChange={setScope} />
      </header>
      <div className="weather-chart-head">
        <VariableTabs available={available} value={variable} onChange={onVariable} />
        <div className="weather-chart-actions">
          <button type="button" className="weather-observation-toggle" onClick={onVerify} aria-pressed={Boolean(verify)}
            disabled={verify?.status === 'loading'}>
            <span aria-hidden="true" />{verify?.status === 'loading' ? 'Đang đọc quan trắc…' : 'Quan trắc thực tế'}
          </button>
          <button type="button" className="icon-button" onClick={onDetails} aria-label="Chi tiết dự báo" title="Chi tiết dự báo"><Icon name="info" size={17} /></button>
        </div>
      </div>
      <LineChart points={[...chartHistory, ...chartFuture]} lines={chartLines} unit={unit} issued={dayOnly ? undefined : result.issued}
        highlightRange={dayOnly ? undefined : selectedDay} referenceAt={referenceAt}
        onPointSelect={(index) => {
          const slot = dayOnly ? selectedDay.slots[index]?.index : index - chartHistory.length;
          if (slot >= 0) onTarget(slot);
        }}
        crosshair connections={connections} sampleIntervalMs={stepHours * hour} formatTime={forecastTick} formatTooltipTime={forecastTime} detail={lead}
        description={dayOnly ? `${name} ngày ${forecastDate(selectedDay.date)} UTC`
          : `${name} trước và sau mốc phát mô phỏng${selectedDay ? `, làm nổi ngày ${forecastDate(selectedDay.date)} UTC` : ''}`}
        height={287} decimals={2} />
      <div className="weather-chart-footer">
        <small>Phát mô phỏng <b>{forecastTime(result.issued)}</b></small>
      </div>
      {verify?.error && <Empty status="error">{verify.error}</Empty>}
      {result.omitted?.length > 0 && <small>Chạy lại tại trạm này để đối chiếu {result.omitted.map(label).join(', ')}.</small>}
      {verify?.actual && <Evaluation future={chartFuture} predictions={result.predictions} unit={unit} dayOnly={dayOnly} />}
    </div>
  </>;
}

export function Weather({ title }) {
  const options = useRead('/api/weather/options', { enabled: liveEnabled });
  const config = options.data;
  const [station, setStation] = useState('VMI0000VVNB');
  const [selected, setSelected] = useState({ role: '', horizon: 16, date: forecastDate(demoDate), time: '06', compare: null });
  const [channel, setChannel] = useState('temperature');
  const [run, setRun] = useState(null);
  const [showActual, setShowActual] = useState(false);
  const [verification, setVerification] = useState(null);
  const [open, setOpen] = useState(false);
  const [mapMode, setMapMode] = useState('stations');
  const [targetIndex, setTargetIndex] = useState(0);
  const request = useRef(null);
  useEffect(() => () => request.current?.abort(), []);

  const modelList = config?.models ?? [];
  const model = modelList.find(({ role }) => role === selected.role) ??
    modelList.find(({ role, horizons }) => role === 'P-V5' && horizons.includes(16)) ?? modelList.find(({ role }) => role === 'P-V5') ?? modelList[0];
  const horizon = model?.horizons.includes(selected.horizon) ? selected.horizon : model?.horizons[0];
  const stepHours = config?.stepHours ?? 3;
  const compareChoices = [...new Set([...modelRoles, ...modelList.map(({ role }) => role)])]
    .filter((role) => role !== model?.role)
    .map((role) => ({ role, disabled: !modelList.some((item) => item.role === role && item.horizons.includes(horizon)) }));
  const requestedCompare = selected.compare ?? (model?.role === 'P-V5' ? 'A' : '');
  const compare = compareChoices.some((item) => item.role === requestedCompare && !item.disabled) ? requestedCompare : '';
  const first = Date.parse(config?.testStart);
  const last = Date.parse(config?.testEnd) - (horizon ?? 16) * stepHours * hour;
  const minDate = config?.testStart.slice(0, 10) ?? '';
  const maxDate = Number.isFinite(last) ? new Date(last).toISOString().slice(0, 10) : '';
  const parsedDate = parseForecastDate(selected.date);
  const date = parsedDate && minDate <= parsedDate && parsedDate <= maxDate ? parsedDate : null;
  const times = Array.from({ length: 24 / stepHours }, (_, index) => String(index * stepHours).padStart(2, '0'))
    .filter((time) => {
      const point = Date.parse(`${date}T${time}:00:00Z`);
      return first <= point && point <= last;
    });
  const time = times.includes(selected.time) ? selected.time : times[0];
  const gridAt = time ? `${date}T${time}:00:00Z` : null;
  const lag = config?.availabilityLagMinutes ?? 30;
  const issueChoices = times.map((item) => {
    const gridTime = Date.parse(`${date}T${item}:00:00Z`);
    return [item, new Date(gridTime + lag * 60000).toISOString().slice(11, 16)];
  });
  const [ , issueTime] = issueChoices.find(([value]) => value === time) ?? [];
  const models = [model?.role, ...(compare ? [compare] : [])];
  const key = JSON.stringify([gridAt, horizon, models]);
  const current = run?.key === key ? run : null;
  const result = resultForStation(current?.result, station);
  const verifyKey = showActual && result ? `${key}|${station}` : null;
  const verified = verifyKey ? verification?.key === verifyKey ? verification : { status: 'loading' } : null;
  const stationList = archive.stations.filter((item) => !config?.stations || config.stations.includes(item.id));
  const stationInfo = stationList.find((item) => item.id === station);
  const available = config?.channels ?? Object.keys(variables);
  const variable = available.includes(channel) ? channel : available[0];
  const mapFrame = mapMode === 'forecast' ? forecastMapFrame(current?.result, variable, targetIndex) : null;
  const targetAt = current?.result?.predictions[0].points[targetIndex]?.at;
  const availableMapVariables = Object.fromEntries(available.map((id) => [id, mapVariables[id]]));
  const set = (property, value) => setSelected((current) => ({ ...current, [property]: value }));
  const updateStation = (id) => { if (stationList.some((item) => item.id === id)) setStation(id); };

  useEffect(() => {
    if (!verifyKey) return;
    const controller = new AbortController();
    post('observations', { station, gridAt, horizon }, controller.signal)
      .then(({ actual }) => { if (!controller.signal.aborted) setVerification({ key: verifyKey, actual }); })
      .catch((error) => { if (!controller.signal.aborted) setVerification({ key: verifyKey, error: error.message }); });
    return () => controller.abort();
  }, [verifyKey, station, gridAt, horizon]);

  async function submit(event) {
    event.preventDefault();
    if (!model || !gridAt || !horizon || run?.status === 'loading') return;
    setShowActual(false);
    setVerification(null);
    setOpen(false);
    const controller = new AbortController();
    request.current = controller;
    setRun({ key, status: 'loading' });
    try {
      const result = await post('forecast', { station, gridAt, horizon, models, includeNetwork: true }, controller.signal);
      setRun({ key, result, receivedAt: new Date().toISOString() });
      setTargetIndex(0);
      setMapMode('forecast');
    } catch (error) {
      if (!controller.signal.aborted) setRun({ key, error: error.message });
    }
  }

  return <>
    <header className="page-heading weather-heading">
      <h1 lang="en">{title}</h1>
      <div className="weather-mode"><strong className="weather-eyebrow">Mô phỏng lịch sử</strong>
        <span>{date && issueTime ? `${forecastDate(date)} · ${issueTime} UTC` : 'UTC'}</span></div>
    </header>
    <section className="weather-form-panel" aria-label="Thiết lập dự báo">
      <form onSubmit={submit}>
        <div className="weather-form-controls">
          <MenuSelect searchable label="Trạm quan trắc" value={station} choices={stationList.map((item) => [item.id, stationTitle(item)])} onChange={updateStation} />
          <Select label="Mô hình" value={model?.role ?? ''} choices={modelList.length ? modelList.map(({ role }) => [role, label(role)]) : [['', 'Chưa khả dụng']]} onChange={(value) => set('role', value)} disabled={!model} />
          <Select label="Khoảng dự báo" value={horizon ?? ''} choices={model ? model.horizons.map((h) => [h, `${h * stepHours / 24} ngày`]) : [['', '—']]} onChange={(value) => set('horizon', Number(value))} disabled={!model} />
          <DateField value={selected.date} date={date} min={minDate || undefined} max={maxDate || undefined} onChange={(value) => set('date', value)} disabled={!model} />
          <Select label="Giờ phát · UTC" value={time ?? ''} choices={issueChoices.length ? issueChoices : [['', '—']]}
            onChange={(value) => set('time', value)} disabled={!model || !issueChoices.length} />
          <button type="submit" className="primary" disabled={!model || !gridAt || run?.status === 'loading'}>
            <img src={forecastArrow} alt="" />{run?.status === 'loading' ? 'Đang dự báo…' : 'Tạo dự báo'}
          </button>
          {model && <ComparisonPicker choices={compareChoices} value={compare} horizonDays={horizon * stepHours / 24}
            onChange={(value) => set('compare', value)} />}
        </div>
        {model && !date && <small className="weather-date-hint">Nhập ngày dd/mm/yyyy từ {forecastDate(minDate)} đến {forecastDate(maxDate)} UTC.</small>}
      </form>
    </section>
    <div className="weather-on-demand">
      <div className="weather-stack">
        <section className="weather-result" aria-label="Kết quả dự báo">
          {result ? <ForecastPlot key={current.receivedAt} result={result} station={stationInfo} targetIndex={targetIndex} onTarget={setTargetIndex}
            variable={variable} available={available} onVariable={setChannel} stepHours={stepHours} referenceAt={targetAt}
            verify={verified} onVerify={() => { setVerification(null); setShowActual((value) => !value); }} onDetails={() => setOpen(true)} /> :
            <div className="weather-empty">
              {!liveEnabled ? <Empty status="unavailable">Khởi chạy Vite ở chế độ dev để gọi worker PyTorch trên máy.</Empty> :
                options.status === 'loading' ? <Empty status="loading">Đang kiểm tra tập Việt Nam và checkpoint…</Empty> :
                options.message ? <Empty status="error">{options.message}</Empty> :
                !model ? <><Empty status="unavailable">Chưa có checkpoint tương thích để chạy dự báo.</Empty>
                  <Details label="Kiểm tra cài đặt"><ul>{config?.warnings.map((warning) => <li key={warning}>{warning}</li>)}</ul></Details></> :
                current?.status === 'loading' ? <Empty status="loading">Đang chạy suy luận PyTorch trên CPU…</Empty> :
                current?.error ? <Empty status="error">{current.error}</Empty> :
                current?.result ? <Empty>Tạo dự báo để xem kết quả ở trạm vừa chọn.</Empty> :
                <Empty>Chọn trạm và giờ phát để xem dự báo.</Empty>}
            </div>}
        </section>
      </div>
      <WeatherMap station={station} onSelect={updateStation} stations={config?.stations} mode={mapMode} onMode={setMapMode}
        frame={mapFrame} targetAt={targetAt} index={targetIndex} horizon={current?.result?.horizon ?? 0} onIndex={setTargetIndex}
        variable={variable} variables={availableMapVariables} onVariable={setChannel} modelName={mapFrame && label(mapFrame.role)} stationCount={stationList.length} />
    </div>
    {open && result && <ForecastDetails result={result} variable={variable} receivedAt={current.receivedAt} onClose={() => setOpen(false)} />}
  </>;
}
