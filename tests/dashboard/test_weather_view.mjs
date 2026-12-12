import assert from 'node:assert/strict';
import { test } from 'node:test';
import { caseScores, forecastConnections, forecastDate, forecastDays, forecastMapFrame, forecastSummary, forecastTime, hour, parseForecastDate,
  resultForStation, stationTitle } from '../../demo/src/weather-view.js';

test('UTC days retain partial groups at the original forecast timestamps', () => {
  const first = Date.parse('2024-01-06T09:00:00Z');
  const points = Array.from({ length: 16 }, (_, i) => ({
    at: new Date(first + 3 * i * hour).toISOString(),
    values: { temperature: i - 5, relative_humidity: i + 40, wind_speed: i / 5 },
  }));
  const days = forecastDays(points);
  assert.deepEqual(days.map(({ date, count, high, low }) => [date, count, high, low]), [
    ['2024-01-06', 5, -1, -5], ['2024-01-07', 8, 7, 0], ['2024-01-08', 3, 10, 8],
  ]);
  assert.equal(days[0].end, days[1].start);
  assert.deepEqual(days.map(({ slots }) => slots.map(({ index }) => index)), [
    [0, 1, 2, 3, 4], [5, 6, 7, 8, 9, 10, 11, 12], [13, 14, 15],
  ]);
  assert.equal(days[1].slots[5].point, points[10]);
  assert.deepEqual(forecastSummary(points), { high: 10, low: -5, humidity: 47.5, wind: 1.5 });
});

test('forecast labels use padded UTC dates and match NOAA metadata before applying aliases', () => {
  assert.equal(forecastDate('2024-02-09'), '09/02/2024');
  assert.equal(forecastTime('2024-02-09T03:30:00Z'), '03:30 · 09/02/2024 UTC');
  assert.equal(parseForecastDate('09/02/2024'), '2024-02-09');
  assert.equal(parseForecastDate('29/02/2024'), '2024-02-29');
  assert.equal(parseForecastDate('30/02/2024'), null);
  assert.equal(parseForecastDate('9/02/2024'), null);
  assert.equal(stationTitle({ id: 'VMI0000VVNB', name: 'NOIBAI INTL' }), 'Nội Bài');
  assert.equal(stationTitle({ id: 'VMI0000VVNB', name: 'OTHER' }), 'OTHER');
});

test('case metrics omit missing actuals and report the evaluated sample count per model', () => {
  const points = [{ actual: 0, A: 3, 'P-V5': 1 }, { actual: null, A: 99, 'P-V5': 99 }, { actual: 4, A: 3, 'P-V5': 7 }];
  assert.deepEqual(caseScores(points, 'A'), { count: 2, mae: 2, rmse: Math.sqrt(5) });
  assert.deepEqual(caseScores(points, 'P-V5'), { count: 2, mae: 2, rmse: Math.sqrt(5) });
  assert.deepEqual(caseScores([{ actual: null, A: 3 }], 'A'), { count: 0, mae: null, rmse: null });
});

test('chart joins adjacent grid times per model and leaves missing boundary values open', () => {
  const history = [{ at: '2024-01-06T03:00:00Z', history: 4 }, { at: '2024-01-06T06:00:00Z', history: 0 }];
  const first = { at: '2024-01-06T09:00:00.000Z', A: 0, B: -1, C: null };
  const future = [first, { at: '2024-01-06T12:00:00Z', A: 1, B: 2, C: 3 }];
  assert.deepEqual(forecastConnections(history, future, ['A', 'B', 'C'], 3), [
    { from: 1, to: 2, fromKey: 'history', toKey: 'A' },
    { from: 1, to: 2, fromKey: 'history', toKey: 'B' },
  ]);
  assert.deepEqual(forecastConnections(history, future.slice(1), ['A'], 3), []);
  assert.deepEqual(forecastConnections([history[0], { ...history[1], history: null }], future, ['A'], 3), []);
  assert.deepEqual(forecastConnections([], future, ['A'], 3), []);
  assert.deepEqual(forecastConnections(history, [], ['A'], 3), []);
});

test('the map and station chart agree on station order, timestamp and model coverage', () => {
  const points = [{ at: '2024-01-06T09:00:00Z', values: { temperature: 10 } }, { at: '2024-01-06T12:00:00Z', values: { temperature: 17 } }];
  const result = { station: 'S1', predictions: [{ role: 'A', points }, { role: 'P-V5', points, network: [[[10], [18]], [[17], [21]]] }],
    network: { stations: ['S1', 'S2'], channels: ['temperature'], lastObserved: [[null], [null]], history: [] } };
  const layer = forecastMapFrame(result, 'temperature', 1);
  const selected = resultForStation(result, 'S2');
  assert.deepEqual(selected.omitted, ['A']);
  assert.equal(layer.role, selected.predictions[0].role);
  assert.equal(layer.at, selected.predictions[0].points[1].at);
  assert.deepEqual(layer.values.get('S2'), { value: selected.predictions[0].points[1].values.temperature, level: 4 });
  assert.deepEqual([layer.min, layer.max], [10, 21]);
  assert.deepEqual([...forecastMapFrame({ station: 'S1', predictions: [result.predictions[0]] }, 'temperature', 0).values.keys()], ['S1']);
  assert.equal(resultForStation(result, 'S3'), null);
});
