import { useEffect, useRef, useState } from 'react';
import { createPortal } from 'react-dom';
import { archive, fixed } from './data';
import { Icon } from './ui';
import basemap from './assets/station-basemap.json';

const radians = Math.PI / 180;
const project = (lon, lat) => [lon, -Math.log(Math.tan(Math.PI / 4 + lat * radians / 2)) / radians];
const initial = { center: project(108.15, 16.1), zoom: 1 };
const extent = [project(96, 28), project(122, 4)];
const stations = archive.stations.map((station) => ({ ...station, xy: project(station.lon, station.lat) }));
const labels = basemap.labels.map(([name, lon, lat, type]) => ({ name, xy: project(lon, lat), type }));
const localLabels = new Set(['Hải Phòng', 'Huế', 'Cần Thơ']);
const mapPath = (points, closed = false) => `M${points.map(([lon, lat]) => project(lon, lat).map((value) => value.toFixed(4)).join(' ')).join('L')}${closed ? 'Z' : ''}`;
const land = basemap.land.map((rings) => rings.map((ring) => mapPath(ring, true)).join(' ')).join(' ');
const islands = basemap.islands.map((rings) => rings.map((ring) => mapPath(ring, true)).join(' ')).join(' ');
const boundaries = basemap.boundaries.map((line) => mapPath(line)).join(' ');
const clamp = (value, min, max) => min > max ? (min + max) / 2 : Math.max(min, Math.min(value, max));

function fitCamera(center, zoom, size, baseScale) {
  const half = size.map((value) => value / (2 * baseScale * zoom));
  return { zoom, center: center.map((value, axis) => clamp(value, extent[0][axis] + half[axis], extent[1][axis] - half[axis])) };
}

export function StationMap({ selected, onSelect, available, forecast, toolsTarget, stationName = (station) => station.name || station.id }) {
  const frame = useRef(null);
  const drag = useRef(null);
  const [size, setSize] = useState([420, 450]);
  const [camera, setCamera] = useState(initial);
  const [hovered, setHovered] = useState(null);
  const [panning, setPanning] = useState(false);
  const [width, height] = size;
  const baseScale = Math.min(width / 16, height / 17.9);
  const scale = baseScale * camera.zoom;
  const origin = [width / 2 - camera.center[0] * scale, height / 2 - camera.center[1] * scale];
  const screen = (xy) => xy.map((value, index) => origin[index] + value * scale);
  const mark = stations.find((station) => station.id === selected);
  const hoveredStation = stations.find((station) => station.id === hovered);

  useEffect(() => {
    const observer = new ResizeObserver(([entry]) => setSize([entry.contentRect.width, entry.contentRect.height]));
    observer.observe(frame.current);
    return () => observer.disconnect();
  }, []);

  function move(center, zoom = camera.zoom) {
    setCamera(fitCamera(center, zoom, size, baseScale));
  }

  useEffect(() => {
    if (!mark) return;
    setHovered(null);
    setCamera((previous) => {
      const [x, y] = mark.xy.map((value, axis) => size[axis] / 2 + (value - previous.center[axis]) * baseScale * previous.zoom);
      return x < 25 || x > width - 25 || y < 25 || y > height - 65
        ? fitCamera(mark.xy, previous.zoom, size, baseScale)
        : previous;
    });
  }, [mark, size, baseScale, width, height]);

  function zoom(amount) {
    move(camera.center, clamp(camera.zoom * amount, 1, 4.5));
  }

  function zoomAt(event) {
    if (event.target.closest('button') || camera.zoom >= 4.5) return;
    const nextZoom = Math.min(camera.zoom * 1.4, 4.5);
    const rect = event.currentTarget.getBoundingClientRect();
    const cursor = [event.clientX - rect.left - width / 2, event.clientY - rect.top - height / 2];
    move(camera.center.map((value, i) => value + cursor[i] * (1 / scale - 1 / (baseScale * nextZoom))), nextZoom);
  }

  function keyMap(event) {
    if (event.target !== frame.current) return;
    const moves = { ArrowLeft: [-45, 0], ArrowRight: [45, 0], ArrowUp: [0, -45], ArrowDown: [0, 45] };
    if (moves[event.key]) {
      event.preventDefault();
      move(camera.center.map((value, index) => value + moves[event.key][index] / scale));
    } else if (['+', '=', '-', 'Home'].includes(event.key)) {
      event.preventDefault();
      if (event.key === 'Home') setCamera(initial);
      else zoom(event.key === '-' ? 1 / 1.4 : 1.4);
    }
  }

  function startPan(event) {
    if (event.button !== 0 || event.target.closest('button, a')) return;
    event.currentTarget.setPointerCapture(event.pointerId);
    drag.current = { start: [event.clientX, event.clientY], center: camera.center };
    setHovered(null);
    setPanning(true);
  }

  function pan(event) {
    if (!drag.current) return;
    const offset = [event.clientX, event.clientY].map((value, i) => (value - drag.current.start[i]) / scale);
    move(drag.current.center.map((value, i) => value - offset[i]));
  }

  function endPan() {
    drag.current = null;
    setPanning(false);
  }

  const tooltip = hoveredStation && screen(hoveredStation.xy);
  const hoveredValue = forecast?.get(hovered);
  const selectedValue = forecast?.get(selected);
  const tools = <div className="map-tools">
    <button className="icon-button" type="button" aria-label="Phóng to bản đồ" title="Phóng to" disabled={camera.zoom >= 4.5} onClick={() => zoom(1.4)}><Icon name="plus" size={17} /></button>
    <button className="icon-button" type="button" aria-label="Thu nhỏ bản đồ" title="Thu nhỏ" disabled={camera.zoom <= 1} onClick={() => zoom(1 / 1.4)}><Icon name="minus" size={17} /></button>
    <button className="icon-button" type="button" aria-label="Đặt lại bản đồ" title="Đặt lại bản đồ" onClick={() => setCamera(initial)}><Icon name="locate" size={17} /></button>
  </div>;
  return <div className="station-map" data-forecast={forecast ? 'true' : undefined}>
    <div className={`map-frame ${panning ? 'panning' : ''}`} ref={frame} tabIndex="0" aria-label="Bản đồ trạm. Phím mũi tên để kéo, cộng trừ để thu phóng."
      onKeyDown={keyMap} onPointerDown={startPan} onPointerMove={pan} onLostPointerCapture={endPan} onDoubleClick={zoomAt}>
      <svg aria-hidden="true" viewBox={`0 0 ${width} ${height}`} className="geographic-map">
        <g transform={`translate(${origin.join(' ')}) scale(${scale})`}>
          <path className="map-land" d={land} fillRule="evenodd" />
          <path className="map-minor-islands" d={islands} />
          <path className="map-boundaries" d={boundaries} />
        </g>
        {labels.filter(({ name }) => camera.zoom >= 1.35 || !localLabels.has(name)).map(({ name, xy, type }) => {
          const [x, y] = screen(xy);
          return <g key={name} className={`map-place ${type}`}>
            {type === 'city' && <circle cx={x} cy={y} r="1.6" />}
            {type === 'islands' && <circle className="island-label-anchor" cx={x} cy={y} r="2.2" />}
            <text x={x + (type === 'city' ? 8 : 0)} y={y + (type === 'islands' ? 14 : -7)} textAnchor={type === 'city' ? 'start' : 'middle'}>{name}</text>
          </g>;
        })}
      </svg>
      {stations.map((station) => {
        const [x, y] = screen(station.xy);
        if (x < -12 || y < -12 || x > width + 12 || y > height + 12) return null;
        const value = forecast?.get(station.id);
        const unavailable = forecast ? !value : available && !available.includes(station.id);
        return <button key={station.id} type="button" className={`map-marker ${station.id === selected ? 'selected' : ''} ${unavailable ? 'no-output' : ''}`}
          style={{ left: x, top: y, '--station-forecast': value?.color }} aria-pressed={station.id === selected}
          aria-label={`${station.id} ${stationName(station)}${forecast ? ` · ${value?.text ?? 'Chưa có dự báo'}` : ''}`}
          onPointerEnter={() => setHovered(station.id)} onPointerLeave={() => setHovered(null)} onFocus={() => setHovered(station.id)} onBlur={() => setHovered(null)}
          onClick={() => onSelect(station.id)} />;
      })}
      {tooltip && <div className="map-tooltip" role="tooltip" style={{ left: clamp(tooltip[0], 90, width - 90), top: Math.max(87, tooltip[1] - 13) }}>
        <strong>{stationName(hoveredStation)}</strong><span>{hoveredStation.id}</span>
        {forecast && <b className="station-forecast-value">{hoveredValue?.text ?? 'Chưa có dự báo'}</b>}
        <span>{fixed(hoveredStation.lat, 4)}°, {fixed(hoveredStation.lon, 4)}° · {fixed(hoveredStation.elevation, 1)} m</span>
      </div>}
    </div>
    <div className="map-label"><strong>Việt Nam</strong><small>{forecast ? `${forecast.size}/${stations.length} trạm có dự báo` : `${stations.length} trạm quan trắc`}</small></div>
    {toolsTarget ? createPortal(tools, toolsTarget) : tools}
    {mark && <div className="station-detail"><div><Icon name="pin" size={15} /><strong>{stationName(mark)}</strong></div>
      <small>{mark.id}</small>
      {forecast ? <span className="station-forecast-value">{selectedValue?.text ?? 'Chưa có dự báo'}</span>
        : <span>{fixed(mark.lat, 4)}°, {fixed(mark.lon, 4)}° · {fixed(mark.elevation, 1)} m</span>}</div>}
    <a className="map-credit" href="https://www.naturalearthdata.com/about/" target="_blank" rel="noreferrer">Natural Earth</a>
  </div>;
}
