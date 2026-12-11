import { useEffect, useState } from 'react';
import archive from './archive.json';

export { archive };
export const liveEnabled = import.meta.env.DEV;
export const repo = 'https://github.com/tiendze/bigdata-weather-forecasting/blob/main/';
export const channels = {
  temperature: ['Nhiệt độ', '°C'],
  dew_point_temperature: ['Điểm sương', '°C'],
  relative_humidity: ['Độ ẩm tương đối', '%'],
  pressure: ['Áp suất', 'hPa'],
  wind_speed: ['Tốc độ gió', 'm/s'],
  visibility: ['Tầm nhìn', 'km'],
};
const formatters = new Map();
export function number(value, decimals = 0) {
  if (!Number.isFinite(value)) return 'N/A';
  if (!formatters.has(decimals)) formatters.set(decimals, new Intl.NumberFormat('vi-VN', { maximumFractionDigits: decimals }));
  return formatters.get(decimals).format(value);
}
export function fixed(value, decimals = 2) {
  if (!Number.isFinite(value)) return 'N/A';
  return value.toLocaleString('vi-VN', { minimumFractionDigits: decimals, maximumFractionDigits: decimals });
}
const clock = new Intl.DateTimeFormat('vi-VN', { timeZone: 'UTC', dateStyle: 'short', timeStyle: 'medium' });
const date = new Intl.DateTimeFormat('vi-VN', { timeZone: 'UTC', dateStyle: 'short' });
export const utc = (value) => value ? `${clock.format(new Date(value))} UTC` : 'N/A';
export const day = (value) => value ? date.format(new Date(value)) : 'N/A';
export const shortHost = (host) => host?.split('.')[0].split(':')[0].toLowerCase();
export const modelName = (name) => ({ A_h8_l96: 'A · iTransformer theo trạm', B_h8_l96: 'B · DLinear theo trạm' })[name] ?? name;

export function useRead(url, { enabled = true, interval = 0 } = {}) {
  const [state, setState] = useState({ url: null, status: 'idle', data: null, message: '' });
  useEffect(() => {
    if (!enabled || !url) return;
    const controller = new AbortController();
    let timer;
    async function load() {
      try {
        const response = await fetch(url, { signal: controller.signal, cache: 'no-store' });
        const data = await response.json();
        if (controller.signal.aborted) return;
        setState({ url, status: response.ok ? 'ready' : response.status === 501 ? 'unavailable' : 'disconnected',
          data: response.ok ? data : null, message: data.message || '' });
      } catch {
        if (!controller.signal.aborted) setState({ url, status: 'disconnected', data: null, message: 'Không truy cập được API cục bộ.' });
      } finally {
        if (interval && !controller.signal.aborted) timer = setTimeout(load, interval);
      }
    }
    load();
    return () => { controller.abort(); clearTimeout(timer); };
  }, [url, enabled, interval]);
  return state.url === url ? state : { url, status: enabled ? 'loading' : 'idle', data: null, message: '' };
}
