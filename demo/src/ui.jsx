import { useEffect, useId, useRef } from 'react';
import { day, repo } from './data';

// Small Lucide icon subset. Attribution: https://lucide.dev/license
const icons = {
  home: 'm3 10 9-7 9 7v9a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2z M9 21v-7h6v7',
  logo: 'M2 12h4l3-8 4 16 3-8h6', overview: 'M3 3h7v9H3z M14 3h7v5h-7z M14 12h7v9h-7z M3 16h7v5H3z',
  server: 'M4 3h16a2 2 0 0 1 2 2v4a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2z M4 13h16a2 2 0 0 1 2 2v4a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2v-4a2 2 0 0 1 2-2z M6 7h.01 M6 17h.01',
  layers: 'm12 2 10 5-10 5L2 7z M2 12l10 5 10-5 M2 17l10 5 10-5',
  radio: 'M2 12h2 M20 12h2 M5 5l2 2 M17 17l2 2 M12 2v2 M12 20v2 M5 19l2-2 M17 7l2-2 M12 8a4 4 0 1 0 0 8 4 4 0 0 0 0-8z',
  database: 'M20 5a8 3 0 1 1-16 0 8 3 0 0 1 16 0z M4 5v14a8 3 0 0 0 16 0V5 M4 12a8 3 0 0 0 16 0',
  cpu: 'M7 7h10v10H7z M10 10h4v4h-4z M9 3v4 M15 3v4 M9 17v4 M15 17v4 M3 9h4 M3 15h4 M17 9h4 M17 15h4',
  map: 'm3 6 6-3 6 3 6-3v15l-6 3-6-3-6 3z M9 3v15 M15 6v15',
  pin: 'M20 10c0 5-8 11-8 11S4 15 4 10a8 8 0 1 1 16 0z M12 7a3 3 0 1 0 0 6 3 3 0 0 0 0-6z',
  arrow: 'M4 12h15m-6-6 6 6-6 6', external: 'M13 5h6v6 M19 5l-9 9 M16 13v6H5V8h6',
  play: 'm8 5 12 7-12 7z', pause: 'M8 5h3v14H8z M15 5h3v14h-3z', reset: 'M3 12a9 9 0 1 1 3 7 M3 4v8h8',
  clock: 'M12 22a10 10 0 1 0 0-20 10 10 0 0 0 0 20z M12 6v6l4 2',
  file: 'M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z M14 2v6h6 M8 13h8 M8 17h8',
  chart: 'M3 3v18h18 M7 14l4-4 4 2 5-6', spark: 'M13 2 3 14h8l-1 8 10-12h-8z',
  thermometer: 'M14 14V5a2 2 0 0 0-4 0v9a4 4 0 1 0 4 0z M12 10v6',
  droplet: 'M12 2.7 6.5 9.5a7 7 0 1 0 11 0z M9 14a3 3 0 0 0 3 3',
  gauge: 'M4.9 19.1a10 10 0 1 1 14.2 0z M12 15l4-4',
  wind: 'M3 8h12a2.5 2.5 0 1 0-2.45-3 M2 12h17a2.5 2.5 0 1 1-2.45 3 M4 16h7a2.5 2.5 0 1 1-2.45 3',
  calendar: 'M8 2v4 M16 2v4 M3 10h18 M5 4h14a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2z',
  high: 'M12 20V4 M6 10l6-6 6 6', low: 'M12 4v16 M6 14l6 6 6-6',
  weather: 'M7 18h11a4 4 0 1 0-1-7.87A5 5 0 0 0 7.25 12H7a3 3 0 1 0 0 6z M4 8h.01 M8 5V3 M3 5l1.5 1.5',
  network: 'M9 2h6v6H9z M2 16h6v6H2z M16 16h6v6h-6z M12 8v4 M5 16v-4h14v4',
  info: 'M12 22a10 10 0 1 0 0-20 10 10 0 0 0 0 20z M12 11v5 M12 7h.01',
  close: 'm6 6 12 12 M18 6 6 18',
  chevron: 'm9 18 6-6-6-6',
  plus: 'M12 5v14 M5 12h14',
  minus: 'M5 12h14',
  locate: 'M12 3v3 M12 18v3 M3 12h3 M18 12h3 M18 12a6 6 0 1 1-12 0 6 6 0 0 1 12 0z',
  sun: 'M16 12a4 4 0 1 1-8 0 4 4 0 0 1 8 0z M12 2v2 M12 20v2 M4.93 4.93l1.42 1.42 M17.65 17.65l1.42 1.42 M2 12h2 M20 12h2 M4.93 19.07l1.42-1.42 M17.65 6.35l1.42-1.42',
  moon: 'M20.99 12.79A9 9 0 0 1 11.21 3a7 7 0 0 0 9.78 9.79z',
  monitor: 'M3 4h18v13H3z M12 17v4 M8 21h8',
  sidebarClose: 'M4 4h16a2 2 0 0 1 2 2v12a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2z M9 4v16 M16 9l-3 3 3 3',
  sidebarOpen: 'M4 4h16a2 2 0 0 1 2 2v12a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2z M9 4v16 M13 9l3 3-3 3',
};

export function Icon({ name, size = 19 }) {
  return <svg aria-hidden="true" width={size} height={size} viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.65" strokeLinecap="round" strokeLinejoin="round"><path d={icons[name] ?? icons.info} /></svg>;
}

export const MODES = { recorded: 'Recorded Run Replay', live: 'Live', historical: 'Historical Data Replay' };
export function PageHeading({ title, children }) {
  return <header className="page-heading"><h1 lang="en">{title}</h1>{children && <div className="heading-actions">{children}</div>}</header>;
}
export function Details({ label, children, className = '' }) {
  return <details className={`details ${className}`}><summary><Icon name="chevron" size={15} />{label}</summary><div className="details-body">{children}</div></details>;
}
export function Dialog({ title, onClose, drawer = false, children }) {
  const dialog = useRef(null);
  const id = useId();
  useEffect(() => {
    dialog.current.showModal();
  }, []);
  return <dialog ref={dialog} className={drawer ? 'dialog drawer' : 'dialog'} aria-labelledby={id} onClose={onClose} onClick={(event) => {
    if (event.target === event.currentTarget) event.currentTarget.close();
  }}><div className="dialog-sheet"><header><h2 id={id}>{title}</h2><button type="button" className="icon-button" aria-label="Đóng" onClick={() => dialog.current.close()}><Icon name="close" /></button></header>{children}</div></dialog>;
}
export function Source({ at, path, children }) {
  return <span className="source">{path ? <a href={path.startsWith('http') ? path : `${repo}${path}`} target="_blank" rel="noreferrer">{children || 'Nguồn số liệu'} <Icon name="external" size={12} /></a> : children}{at && <span> · {day(at)}</span>}</span>;
}
export function Switch({ label, value, values, onChange }) {
  return <div className="switch" role="group" aria-label={label}>{values.map(([id, text, disabled]) =>
    <button key={id} type="button" aria-pressed={value === id} disabled={disabled} onClick={() => onChange(id)}>{text}</button>)}</div>;
}
export function Select({ label, value, choices, onChange, disabled = false }) {
  return <label className="field"><span>{label}</span><select disabled={disabled} value={value} onChange={(event) => onChange(event.target.value)}>
    {choices.map(([id, text]) => <option key={id} value={id}>{text}</option>)}
  </select></label>;
}
export function Empty({ children, status = 'empty' }) {
  return <div role="status" className={`empty ${status}`}><Icon name={status === 'loading' ? 'clock' : 'info'} />{children}</div>;
}

