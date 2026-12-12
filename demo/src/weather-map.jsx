import { useState } from 'react';
import { fixed } from './data';
import { StationMap } from './station-map';
import { Select } from './ui';
import { forecastTime, stationTitle } from './weather-view';

export function WeatherMap({ station, onSelect, stations, mode, onMode, frame, targetAt, index, horizon, onIndex, variable, variables, onVariable, modelName, stationCount }) {
  const [toolsTarget, setToolsTarget] = useState(null);
  const unit = variables[variable][1];
  const values = frame && new Map([...frame.values].map(([id, { value, level }]) => [id, {
    color: `var(--map-forecast-${level})`, text: `${fixed(value, 1)} ${unit}`,
  }]));
  return <section className="weather-map" aria-label="Bản đồ trạm khí tượng">
    <header className="weather-map-toolbar">
      <div className="weather-map-heading"><h2>Mạng lưới dự báo</h2><small>{frame ? `${frame.values.size}/${stationCount} trạm có dự báo` : `${stationCount} trạm quan trắc`}</small></div>
      <div className="weather-map-controls">
        <div className="weather-map-modes" role="group" aria-label="Lớp bản đồ">
          <button type="button" aria-pressed={mode === 'stations' || !horizon} onClick={() => onMode('stations')}>Trạm</button>
          <button type="button" aria-pressed={mode === 'forecast' && horizon > 0} onClick={() => onMode('forecast')} disabled={!horizon}
            title={horizon ? 'Xem giá trị tại từng trạm' : 'Tạo dự báo để mở lớp giá trị'}>Giá trị dự báo</button>
        </div>
        {mode === 'forecast' && horizon > 0 && <Select label="Biến trên bản đồ" value={variable}
          choices={Object.entries(variables).map(([id, [name, unit]]) => [id, `${name} · ${unit}`])} onChange={onVariable} />}
        <div className="weather-map-zoom" ref={setToolsTarget} />
      </div>
    </header>
    <div className="weather-map-canvas">
      <StationMap selected={station} onSelect={onSelect} available={stations} forecast={values} stationName={stationTitle} toolsTarget={toolsTarget} />
    </div>
    {targetAt && <footer className="weather-map-footer">
      {frame && <div className="weather-map-scale" aria-label={`Thang giá trị của ${modelName} trong toàn khoảng dự báo`}>
        <b>{modelName} · {variables[variable][0]} {unit}</b>
        <div className="weather-map-scale-ticks"><small>{fixed(frame.min, 1)}</small><small>{fixed(frame.max, 1)}</small></div>
        <div className="weather-map-legend" data-flat={frame.min === frame.max} />
      </div>}
      <label className="weather-map-time">
        <span><b>{forecastTime(targetAt)}</b><small>{index + 1}/{horizon} mốc</small></span>
        <input type="range" min="0" max={horizon - 1} step="1" value={index}
          style={{ '--weather-timeline-progress': `${100 * index / Math.max(1, horizon - 1)}%` }}
          onChange={(event) => onIndex(Number(event.target.value))}
          aria-label="Mốc đích trên bản đồ" aria-valuetext={forecastTime(targetAt)} />
      </label>
    </footer>}
  </section>;
}
