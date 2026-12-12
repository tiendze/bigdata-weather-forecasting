// Local spellings of the station labels in data/ghcnh-station-list.csv.
// WMO 48918: https://jmes.humg.edu.vn/images/paper/2020/15.%20Nong%20thi%20Oanh.pdf#page=10
const vietnameseNames = {
  VMI0000VVNB: ['NOIBAI INTL', 'Nội Bài'],
  VMI0000VVNT: ['NHA TRANG', 'Nha Trang'],
  VMI0000VVPB: ['PHUBAI', 'Phú Bài'],
  VMI0000VVQN: ['QUY NHON', 'Quy Nhơn'],
  VMI0000VVTS: ['TANSONNHAT INTL', 'Tân Sơn Nhất'],
  VMM00048803: ['LAO CAI', 'Lào Cai'],
  VMM00048806: ['SON LA', 'Sơn La'],
  VMM00048808: ['CAO BANG', 'Cao Bằng'],
  VMM00048823: ['NAM DINH', 'Nam Định'],
  VMM00048825: ['HA DONG', 'Hà Đông'],
  VMM00048826: ['PHU LIEN', 'Phù Liễn'],
  VMM00048830: ['LANG SON', 'Lạng Sơn'],
  VMM00048838: ['MONG CAI', 'Móng Cái'],
  VMM00048839: ['BACH LONG VI', 'Bạch Long Vĩ'],
  VMM00048840: ['THANH HOA', 'Thanh Hóa'],
  VMM00048848: ['DONG HOI', 'Đồng Hới'],
  VMM00048887: ['PHAN THIET', 'Phan Thiết'],
  VMM00048914: ['CA MAU', 'Cà Mau'],
  VMM00048918: ['CON SON', 'Côn Đảo'],
  'VMU00vinh-1': ['VINH', 'Vinh'],
  'VMUg_ngai-1': ['QUANGNGAI', 'Quảng Ngãi'],
  VMW00041003: ['DA NANG', 'Đà Nẵng'],
};

export function stationTitle(station) {
  const [source, local] = vietnameseNames[station.id] ?? [];
  return station.name === source && local ? local : station.name || station.id;
}

export const hour = 3600000;
const dayLength = hour * 24;
const weekday = new Intl.DateTimeFormat('vi-VN', { weekday: 'short', timeZone: 'UTC' });

export function forecastDate(iso) {
  return iso.slice(0, 10).split('-').reverse().join('/');
}

export function parseForecastDate(value) {
  if (!/^\d{2}\/\d{2}\/\d{4}$/.test(value)) return null;
  const iso = value.split('/').reverse().join('-');
  const time = Date.parse(`${iso}T00:00:00Z`);
  return Number.isFinite(time) && new Date(time).toISOString().startsWith(`${iso}T`) ? iso : null;
}

export const forecastTime = (iso) => iso ? `${iso.slice(11, 16)} · ${forecastDate(iso)} UTC` : 'N/A';
export const forecastTick = ({ at }) => `${at.slice(11, 16)} · ${forecastDate(at).slice(0, 5)}`;

function valuesFor(points, field) {
  return points.map(({ values }) => values[field]).filter(Number.isFinite);
}

function temperatureRange(points) {
  const values = valuesFor(points, 'temperature');
  return { high: values.length ? Math.max(...values) : null, low: values.length ? Math.min(...values) : null };
}

function mean(points, field) {
  const values = valuesFor(points, field);
  return values.length ? values.reduce((sum, value) => sum + value, 0) / values.length : null;
}

export function forecastSummary(points) {
  return { ...temperatureRange(points), humidity: mean(points, 'relative_humidity'), wind: mean(points, 'wind_speed') };
}

export function forecastDays(points) {
  const groups = new Map();
  for (const [index, point] of points.entries()) {
    const date = point.at.slice(0, 10);
    if (!groups.has(date)) groups.set(date, []);
    groups.get(date).push({ index, point });
  }
  return [...groups].map(([date, slots]) => {
    const start = Date.parse(`${date}T00:00:00Z`);
    const group = slots.map(({ point }) => point);
    return { date, weekday: weekday.format(start), start, end: start + dayLength, slots,
      count: valuesFor(group, 'temperature').length, ...temperatureRange(group) };
  });
}

export function valuePosition(value, min, max) {
  return max > min ? (value - min) / (max - min) : .5;
}

export function forecastConnections(history, future, roles, stepHours) {
  const from = history.findLastIndex((point) => Number.isFinite(point.history));
  const first = future[0];
  if (from === -1 || !first || Date.parse(first.at) - Date.parse(history[from].at) !== stepHours * hour) return [];
  return roles.filter((role) => Number.isFinite(first[role])).map((role) => ({
    from, to: history.length, fromKey: 'history', toKey: role,
  }));
}

export function resultForStation(result, station) {
  if (!result || result.station === station) return result;
  const network = result.network;
  const index = network?.stations.indexOf(station) ?? -1;
  if (index === -1) return null;
  const values = (vector) => Object.fromEntries(network.channels.map((key, j) => [key, vector[j]]));
  const predictions = result.predictions.filter((model) => model.network).map((model) => ({ ...model,
    points: model.points.map(({ at }, i) => ({ at, values: values(model.network[i][index]) })),
  }));
  return { ...result, station, predictions, omitted: result.predictions.filter((model) => !model.network).map(({ role }) => role),
    history: network.history.map(({ at, values: wide }) => ({ at, values: values(wide[index]) })),
    lastObserved: values(network.lastObserved[index]),
  };
}

export function forecastMapFrame(result, variable, index) {
  if (!result) return null;
  const model = result.predictions.find((item) => item.network) ?? result.predictions[0];
  const point = model.points[index];
  if (!point) return null;
  let series = model.points.map(({ values }) => [values[variable]]);
  let stations = [result.station];
  if (model.network) {
    const channel = result.network.channels.indexOf(variable);
    stations = result.network.stations;
    series = model.network.map((step) => step.map((values) => values[channel]));
  }
  const extent = series.flat().filter(Number.isFinite);
  if (!extent.length) return null;
  const min = Math.min(...extent);
  const max = Math.max(...extent);
  const values = new Map();
  series[index].forEach((value, i) => {
    if (Number.isFinite(value)) values.set(stations[i], { value, level: Math.min(4, Math.floor(5 * valuePosition(value, min, max))) });
  });
  return { at: point.at, role: model.role, min, max, values };
}

export function caseScores(points, role) {
  const errors = points.filter((row) => Number.isFinite(row.actual) && Number.isFinite(row[role]))
    .map((row) => row[role] - row.actual);
  const count = errors.length;
  if (!count) return { count, mae: null, rmse: null };
  return { count, mae: errors.reduce((sum, value) => sum + Math.abs(value), 0) / count,
    rmse: Math.sqrt(errors.reduce((sum, value) => sum + value ** 2, 0) / count) };
}
