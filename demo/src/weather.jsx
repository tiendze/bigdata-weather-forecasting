import { useEffect, useId, useRef, useState } from 'react';
import { archive, channels, fixed, liveEnabled, useRead } from './data';
import { LineChart } from './chart';
import { MenuSelect } from './menu-select';
import { Details, Dialog, Empty, Icon, Select } from './ui';
import { WeatherMap } from './weather-map';
import { caseScores, forecastDate, forecastDays, forecastMapFrame, forecastSummary, forecastTick, forecastTime, hour,
  parseForecastDate, resultForStation, stationTitle, valuePosition } from './weather-view';
import forecastArrow from './assets/weather/arrow.svg';
import './weather.css';

const variants = { A: 'Baseline A', B: 'Baseline B' };
const label = (role) => variants[role] ?? role;
const variables = { ...channels, wind_dir_sin: ['Hướng gió (sin)', '1'], wind_dir_cos: ['Hướng gió (cos)', '1'] };
const weatherTabs = [
  ['temperature', 'Nhiệt độ', 'thermometer'], ['relative_humidity', 'Độ ẩm', 'droplet'],
  ['pressure', 'Áp suất', 'gauge'], ['wind_speed', 'Gió', 'wind'],
];
const mapVariables = Object.fromEntries(weatherTabs.map(([id, title]) => [id, [title, variables[id][1]]]));
const weatherWeekday = new Intl.DateTimeFormat('vi-VN', { weekday: 'long', timeZone: 'UTC' });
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

function ForecastSummary({ model, station, targetIndex, days, selected, onSelect, stepHours, comparing }) {
  const target = model.points[targetIndex] ?? model.points[0];
  const temperature = target?.values.temperature;
  const { high, low, humidity, wind } = forecastSummary(model.points);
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
        <p className="weather-temperature">{fixed(temperature, 1)}{Number.isFinite(temperature) && <>°<small>C</small></>}</p>
        <small>Mốc đích · {forecastTime(target?.at)}{comparing && ` · ${label(model.role)}`}</small>
      </div>
      <dl className="weather-summary-metrics">
        {summary.map(([title, value, unit]) => <div key={title}>
          <dt>{title}</dt><dd>{fixed(value, 1)}{Number.isFinite(value) && <small>{unit}</small>}</dd>
        </div>)}
      </dl>
    </div>
    <header className="weather-section-heading"><h2>Dự báo từng ngày</h2><small>Mốc {stepHours} giờ · UTC</small></header>
    <div className="weather-day-strip" aria-label="Dự báo từng ngày UTC">
      {days.map((day) => {
        const date = forecastDate(day.date);
        const name = `${date} UTC, cao ${fixed(day.high, 1)}, thấp ${fixed(day.low, 1)} độ C, ${day.count}/${pointsPerDay} mốc`;
        const lower = valuePosition(day.low, low, high);
        const upper = valuePosition(day.high, low, high);
        return <button key={day.date} type="button" className="weather-day" aria-label={name} aria-pressed={selected?.date === day.date}
          title={name} onClick={() => onSelect(selected?.date === day.date ? null : day)}>
          <span className="weather-day-date"><b>{weatherWeekday.format(new Date(day.date))}</b><time dateTime={day.date} title={date}>{date.slice(0, 5)}</time></span>
          <span className="weather-day-low">{fixed(day.low, 1)}°</span>
          <span className="weather-temp-bar" aria-hidden="true">{day.count > 0 && <i style={{ insetInlineStart: `${lower * 100}%`, width: `${(upper - lower) * 100}%` }} />}</span>
          <strong className="weather-day-high">{fixed(day.high, 1)}°</strong>
          <small>{day.count}/{pointsPerDay} mốc</small>
        </button>;
      })}
    </div>
  </section>;
}

function Evaluation({ future, predictions, unit }) {
  return <div className="weather-case-scores">
    <table>
      <caption>Kiểm chứng cửa sổ đang xem</caption>
      <thead><tr><th scope="col">Mô hình</th><th scope="col">MAE · {unit}</th><th scope="col">RMSE · {unit}</th><th scope="col">Mốc hợp lệ</th></tr></thead>
      <tbody>{predictions.map(({ role }) => {
        const { count, mae, rmse } = caseScores(future, role);
        return <tr key={role}><th scope="row">{label(role)}</th><td>{fixed(mae)}</td><td>{fixed(rmse)}</td><td>{count}/{future.length}</td></tr>;
      })}</tbody>
    </table>
  </div>;
}

function ForecastPlot({ result, station, targetIndex, variable, available, onVariable, stepHours, verify, onVerify, onDetails, referenceAt }) {
  const [selectedDay, setSelectedDay] = useState(null);
  const [name, unit] = variables[variable];
  const [primary] = result.predictions;
  const days = forecastDays(primary.points);
  const actual = new Map((verify?.actual ?? []).map((point) => [point.at, point.values[variable]]));
  const lines = [
    { key: 'history', name: 'Lịch sử', color: 'var(--chart-observation)' },
    ...result.predictions.map((model, index) => ({ key: model.role, name: label(model.role),
      color: index === 0 ? 'var(--chart-forecast)' : 'var(--chart-resource)', dashed: index === 1, emphasis: index === 0 })),
  ];
  if (verify?.actual) lines.push({ key: 'actual', name: 'Quan trắc thực tế', color: 'var(--chart-observation)', dashed: true });
  const history = result.history.slice(-12).map((point) => ({ at: point.at, history: point.values[variable] }));
  const future = primary.points.map((point, index) => ({
    at: point.at, actual: actual.get(point.at),
    ...Object.fromEntries(result.predictions.map((model) => [model.role, model.points[index].values[variable]])),
  }));
  function lead({ at }) {
    const minutes = (Date.parse(at) - Date.parse(result.issued)) / 60000;
    if (minutes <= 0) return 'Trước giờ phát mô phỏng';
    const remainder = minutes % 60;
    return `Sau giờ phát ${Math.floor(minutes / 60)} giờ${remainder ? ` ${remainder} phút` : ''}`;
  }
  return <>
    <ForecastSummary model={primary} station={station} targetIndex={targetIndex} days={days} selected={selectedDay} onSelect={setSelectedDay} stepHours={stepHours} comparing={result.predictions.length > 1} />
    <div className="weather-analysis">
      <header className="weather-section-heading"><h2>Diễn biến {name.toLocaleLowerCase('vi')}</h2>
      <Details label="Dữ liệu theo mốc 3 giờ">
        <div className="weather-table">
          <table><thead><tr><th scope="col">Mốc đích UTC</th>{result.predictions.map((model) => <th scope="col" key={model.role}>{label(model.role)} ({unit})</th>)}
            {verify?.actual && <th scope="col">Quan trắc ({unit})</th>}</tr></thead>
            <tbody>{future.map((point) => <tr key={point.at}><th scope="row">{forecastTime(point.at)}</th>
              {result.predictions.map(({ role }) => <td key={role}>{fixed(point[role])}</td>)}
              {verify?.actual && <td>{fixed(point.actual)}</td>}</tr>)}</tbody></table>
        </div>
      </Details>
      </header>
      <div className="weather-chart-head">
        <VariableTabs available={available} value={variable} onChange={onVariable} />
        <button type="button" className="icon-button" onClick={onDetails} aria-label="Chi tiết dự báo" title="Chi tiết dự báo"><Icon name="info" size={17} /></button>
      </div>
      <LineChart points={[...history, ...future]} lines={lines} unit={unit} issued={result.issued} highlightRange={selectedDay} referenceAt={referenceAt}
        crosshair formatTime={forecastTick} formatTooltipTime={forecastTime} detail={lead}
        description={`${name} trước và sau mốc phát mô phỏng${selectedDay ? `, làm nổi ngày ${forecastDate(selectedDay.date)} UTC` : ''}`}
        height={230} decimals={2} />
      <div className="weather-chart-footer">
        <small>Phát mô phỏng <b>{forecastTime(result.issued)}</b></small>
        <button type="button" className="quiet" onClick={onVerify} aria-pressed={Boolean(verify)}
          disabled={verify?.status === 'loading'}>{verify?.status === 'loading' ? 'Đang đọc quan trắc…' : verify ? 'Ẩn quan trắc thực tế' : 'Hiển thị quan trắc thực tế'}</button>
      </div>
      {verify?.error && <Empty status="error">{verify.error}</Empty>}
      {result.omitted?.length > 0 && <small>Chạy lại tại trạm này để đối chiếu {result.omitted.map(label).join(', ')}.</small>}
      {verify?.actual && <Evaluation future={future} predictions={result.predictions} unit={unit} />}
    </div>
  </>;
}

export function Weather({ title }) {
  const options = useRead('/api/weather/options', { enabled: liveEnabled });
  const config = options.data;
  const [station, setStation] = useState('VMI0000VVNB');
  const [selected, setSelected] = useState({ role: '', horizon: 16, date: forecastDate(demoDate), time: '06', compare: '' });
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
  const compareChoices = modelList.filter((item) => item.role !== model?.role && item.horizons.includes(horizon));
  const compare = compareChoices.some((item) => item.role === selected.compare) ? selected.compare : '';
  const stepHours = config?.stepHours ?? 3;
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
  const mapVariable = Object.hasOwn(mapVariables, variable) ? variable : 'temperature';
  const mapFrame = mapMode === 'forecast' ? forecastMapFrame(current?.result, mapVariable, targetIndex) : null;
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
      <div><h1 lang="en">{title}</h1><p>Khám phá dự báo đa trạm trên dữ liệu lịch sử</p></div>
      <div className="weather-mode"><strong className="weather-eyebrow">Mô phỏng lịch sử</strong>
        <span>{date && issueTime ? `${forecastDate(date)} · ${issueTime} UTC` : 'UTC'}</span></div>
    </header>
    <section className="weather-form-panel" aria-label="Thiết lập dự báo">
      <form onSubmit={submit}>
        <div className="weather-form-controls">
          <MenuSelect searchable label="Trạm quan trắc" value={station} choices={stationList.map((item) => [item.id, stationTitle(item)])} onChange={updateStation} />
          <Select label="Mô hình" value={model?.role ?? ''} choices={modelList.length ? modelList.map(({ role }) => [role, label(role)]) : [['', 'Chưa khả dụng']]} onChange={(value) => set('role', value)} disabled={!model} />
          <Select label="Khoảng dự báo" value={horizon ?? ''} choices={model ? model.horizons.map((h) => [h, `${h / 8} ngày`]) : [['', '—']]} onChange={(value) => set('horizon', Number(value))} disabled={!model} />
          <DateField value={selected.date} date={date} min={minDate || undefined} max={maxDate || undefined} onChange={(value) => set('date', value)} disabled={!model} />
          <Select label="Giờ phát · UTC" value={time ?? ''} choices={issueChoices.length ? issueChoices : [['', '—']]}
            onChange={(value) => set('time', value)} disabled={!model || !issueChoices.length} />
          <button type="submit" className="primary" disabled={!model || !gridAt || run?.status === 'loading'}>
            <img src={forecastArrow} alt="" />{run?.status === 'loading' ? 'Đang dự báo…' : 'Tạo dự báo'}
          </button>
          {model && <Details label={compare ? `So sánh với ${label(compare)}` : 'So sánh mô hình'} className="weather-compare">
            {compareChoices.length > 0 && <Select label="Mô hình đối chiếu" value={compare}
              choices={[[ '', 'Tắt so sánh' ], ...compareChoices.map(({ role }) => [role, label(role)])]} onChange={(value) => set('compare', value)} />}
            {model.role !== 'A' && !compareChoices.some(({ role }) => role === 'A') && <small>Baseline A chưa có checkpoint cho khoảng dự báo này.</small>}
          </Details>}
        </div>
        {model && !date && <small className="weather-date-hint">Nhập ngày dd/mm/yyyy từ {forecastDate(minDate)} đến {forecastDate(maxDate)} UTC.</small>}
      </form>
    </section>
    <div className="weather-on-demand">
      <div className="weather-stack">
        <section className="weather-result" aria-label="Kết quả dự báo">
          {result ? <ForecastPlot result={result} station={stationInfo} targetIndex={targetIndex} variable={variable} available={available} onVariable={setChannel} stepHours={stepHours}
            referenceAt={mapFrame?.at} verify={verified} onVerify={() => { setVerification(null); setShowActual((value) => !value); }} onDetails={() => setOpen(true)} /> :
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
        frame={mapFrame} index={targetIndex} horizon={current?.result?.horizon ?? 0} onIndex={setTargetIndex}
        variable={mapVariable} variables={mapVariables} onVariable={setChannel} modelName={mapFrame && label(mapFrame.role)} stationCount={stationList.length} />
    </div>
    {open && result && <ForecastDetails result={result} variable={variable} receivedAt={current.receivedAt} onClose={() => setOpen(false)} />}
  </>;
}
