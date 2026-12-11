import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { dashboardApi, parseHdfs, parseSpark } from '../../demo/server.js';

const read = (file) => JSON.parse(readFileSync(new URL(file, import.meta.url), 'utf8'));
const archive = read('../../demo/src/archive.json');
const streaming = read('../../demo/src/recorded-stream.json');

test('HDFS snapshot is the cluster header, and benchmark totals match placement', () => {
  const { cluster } = archive;
  const placement = read('../../results/cluster/ingest_placement/20261127T072012Z_fda2b08.json');
  const report = readFileSync(new URL('../../results/cluster/env/cluster_hdfs_report_20261120.txt', import.meta.url), 'utf8');
  assert.equal(cluster.hdfs.total, Number(report.match(/^Configured Capacity: (\d+)/m)[1]));
  assert.equal(cluster.hdfs.used, Number(report.match(/^DFS Used: (\d+)/m)[1]));
  assert.equal(cluster.storage.files, 14771);
  assert.equal(cluster.storage.bytes, Object.values(placement.metrics.nodes).reduce((n, node) => n + node.planned_bytes, 0));
  assert.notEqual(cluster.storage.at.slice(0, 10), cluster.hdfs.at);
});

test('E5 configurations and recorded target timestamps preserve their scope', () => {
  const run = archive.batch.spark.find((item) => item.model === 'A_h8_l96' && item.stations === 100 && item.nodeCount === 3);
  const source = read(`../../results/benchmarks/E5/${run.id}`);
  assert.equal(run.windows, source.config.n_windows);
  assert.equal(run.partitions, source.config.n_tasks);
  assert.equal(run.app, source.config.spark_app_id);
  assert.equal(run.output, source.config.pred_path);
  assert.equal(archive.stations.length, 22);
  assert.equal(Object.keys(streaming.series).length, 22);
  for (const series of Object.values(streaming.series)) {
    for (const [index, point] of series.entries()) {
      assert.equal(Date.parse(point.target) - Date.parse(point.observation), 10800000);
      assert.ok(index === 0 || Date.parse(point.target) > Date.parse(series[index - 1].target));
      assert.ok(Math.abs((Date.parse(point.processed) - Date.parse(point.sent)) / 1000 - point.latency) <= 0.0011);
    }
  }
});

test('JMX fields and Spark worker states preserve gaps and verified states', () => {
  assert.equal(parseHdfs(null, null), null);
  assert.deepEqual(parseHdfs({ beans: [{ CapacityTotal: 1024, CapacityUsed: 700 }, { NumLiveDataNodes: 3 }] }, null),
    { total: 1024, used: 700, nodes: 3, inventory: [] });
  assert.equal(parseHdfs({ beans: [{ CapacityTotal: 1024 }] }, null).used, null);
  assert.equal(parseSpark({ workers: [{ host: 'x', state: 'DEAD' }, { host: 'x', state: 'ALIVE' }, { host: 'x', state: 'DEAD' }] }).workers[0].state, 'ALIVE');
});

test('data routes are read-only and return unavailable instead of replaying archived data', async () => {
  let handler;
  dashboardApi({}).configureServer({ middlewares: { use(callback) { handler = callback; } } });
  async function request(url, method = 'GET') {
    const response = { setHeader() {}, end(body) { this.value = JSON.parse(body); } };
    await handler({ url, method }, response, () => {});
    return response;
  }
  assert.equal((await request('/api/cluster', 'POST')).statusCode, 405);
  assert.equal((await request('/api/stream?station=VMI0000VVNB')).statusCode, 501);
  assert.equal((await request('/api/batch-output?run=example.json')).statusCode, 501);
});
