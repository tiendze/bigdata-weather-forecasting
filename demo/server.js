import { execFile } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { open } from 'node:fs/promises';
import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

const run = promisify(execFile);
const root = fileURLToPath(new URL('../', import.meta.url));
const script = fileURLToPath(new URL('./read_output.py', import.meta.url));
const clusterNodes = JSON.parse(readFileSync(new URL('./src/archive.json', import.meta.url), 'utf8')).cluster.nodes;

async function readJson(url) {
  try {
    const response = await fetch(url, { signal: AbortSignal.timeout(1800), redirect: 'error' });
    return response.ok ? await response.json() : null;
  } catch {
    return null;
  }
}

export function parseHdfs(metrics, info) {
  const beans = metrics?.beans ?? [];
  const find = (key) => beans.find((bean) => Number.isFinite(bean[key]))?.[key] ?? null;
  if (!beans.length) return null;
  let nodes = [];
  try {
    const live = JSON.parse(info?.beans?.[0]?.LiveNodes ?? '{}');
    nodes = Object.entries(live).map(([name, node]) => ({
      hostname: name.split(':')[0], used: node.usedSpace ?? null, capacity: node.capacity ?? null, http: node.infoAddr ?? null,
    }));
  } catch {
    // The aggregate remains useful when the NameNode omits the detailed inventory.
  }
  return { nodes: find('NumLiveDataNodes'), total: find('CapacityTotal'), used: find('CapacityUsed'), inventory: nodes };
}

export function parseSpark(data) {
  if (!Array.isArray(data?.workers)) return null;
  const workers = new Map();
  for (const worker of data.workers) {
    if (typeof worker.host !== 'string') continue;
    const old = workers.get(worker.host);
    if (!old || old.state !== 'ALIVE') workers.set(worker.host, {
      host: worker.host, state: worker.state, cores: worker.cores, coresUsed: worker.coresused,
      memory: worker.memory, memoryUsed: worker.memoryused,
    });
  }
  return { workers: [...workers.values()], activeApps: data.activeapps?.length ?? null };
}

export function parseNodeJmx(data, id, at) {
  const bean = data?.beans?.[0];
  if (!Number.isFinite(bean?.TotalPhysicalMemorySize) || !Number.isFinite(bean.FreePhysicalMemorySize)) return null;
  // The JVM only reports free memory, so this RAM figure includes the page cache. The agent's figure does not.
  return { id, at, source: 'jmx', cpu: bean.SystemCpuLoad >= 0 ? bean.SystemCpuLoad * 100 : null,
    ram: (bean.TotalPhysicalMemorySize - bean.FreePhysicalMemorySize) / 1e9, ramTotal: bean.TotalPhysicalMemorySize / 1e9,
    txRate: null, rxRate: null };
}

// Each agent writes its CSV on its own laptop, so nodes without a fresh local file are read from their DataNode.
async function readResources({ id, hostname }, inventory, env) {
  const sample = await readMonitor(id, env);
  if (sample) return sample;
  const address = inventory?.find((item) => item.hostname === hostname)?.http;
  if (!address) return null;
  const data = await readJson(`http://${address}/jmx?qry=java.lang:type=OperatingSystem`);
  return parseNodeJmx(data, id, new Date().toISOString());
}

async function readMonitor(node, env) {
  const folder = env.BDWF_MONITOR_DIR ? resolve(root, env.BDWF_MONITOR_DIR) : resolve(root, 'logs/monitor');
  let file;
  try {
    file = await open(resolve(folder, `${node}.csv`));
    const { size } = await file.stat();
    const bytes = Buffer.alloc(Math.min(size, 8192));
    const { bytesRead } = await file.read(bytes, 0, bytes.length, size - bytes.length);
    const content = bytes.subarray(0, bytesRead).toString('utf8');
    const lines = content.split(/\r?\n/).slice(size > bytes.length ? 1 : 0, -1);
    const [row, previous] = lines.reverse().map((line) => line.split(',')).filter(([at, id]) => id === node && Number.isFinite(Date.parse(at)));
    if (!row || Date.now() - Date.parse(row[0]) > 30000 || Date.parse(row[0]) - Date.now() > 5000) return null;
    const number = (fields, index) => fields?.[index] && Number.isFinite(Number(fields[index])) ? Number(fields[index]) : null;
    const elapsed = previous ? (Date.parse(row[0]) - Date.parse(previous[0])) / 1000 : 0;
    const rate = (index) => {
      const current = number(row, index);
      const before = number(previous, index);
      return elapsed > 0 && elapsed <= 30 && current !== null && before !== null && current >= before ? (current - before) / elapsed : null;
    };
    return { id: node, at: row[0], source: 'agent', cpu: number(row, 2), ram: number(row, 4), ramTotal: number(row, 5), txRate: rate(6), rxRate: rate(7) };
  } catch {
    return null;
  } finally {
    await file?.close();
  }
}

async function cluster(env) {
  const base = 'http://127.0.0.1:9870/jmx?qry=Hadoop:service=NameNode,name=';
  const [metrics, info, spark, yarn] = await Promise.all([
    readJson(`${base}FSNamesystem*`), readJson(`${base}NameNodeInfo`), readJson('http://127.0.0.1:8080/json/'),
    readJson('http://127.0.0.1:8088/ws/v1/cluster/nodes?states=RUNNING'),
  ]);
  const hdfs = parseHdfs(metrics, info);
  const monitor = await Promise.all(clusterNodes.map((node) => readResources(node, hdfs?.inventory, env)));
  return { hdfs, spark: parseSpark(spark), monitor: monitor.filter(Boolean),
    yarn: yarn ? (yarn.nodes?.node ?? []).map((node) => node.nodeHostName) : null, checkedAt: new Date().toISOString() };
}

async function sparkApplication(env) {
  const port = Number(env.BDWF_SPARK_UI_PORT || 4040);
  if (!Number.isInteger(port) || port < 1 || port > 65535) return { status: 503, data: { message: 'Cổng Spark Application UI không hợp lệ.' } };
  const base = `http://127.0.0.1:${port}`;
  const apps = await readJson(`${base}/api/v1/applications`);
  if (!apps) return { status: 503, data: { message: 'Spark Application UI chưa truy cập được.' } };
  const app = apps[0];
  if (!app) return { status: 200, data: { app: null, checkedAt: new Date().toISOString() } };
  const path = `${base}/api/v1/applications/${encodeURIComponent(app.id)}`;
  const [jobs, stages, executors] = await Promise.all([
    readJson(`${path}/jobs`), readJson(`${path}/stages?status=active`), readJson(`${path}/executors`),
  ]);
  return { status: 200, data: { app: { id: app.id, name: app.name, completed: app.attempts?.[0]?.completed ?? null }, ui: base,
    jobs: jobs?.slice(0, 8), stages: stages?.slice(0, 8), executors: executors?.filter((r) => r.id !== 'driver'),
    checkedAt: new Date().toISOString() } };
}

async function getOutput(env, mode, args) {
  try {
    const { stdout } = await run(env.BDWF_PYTHON || 'python', [script, mode, ...args], {
      cwd: root, timeout: 6000, maxBuffer: 2 * 1024 * 1024, windowsHide: true,
    });
    return { status: 200, data: { ...JSON.parse(stdout), checkedAt: new Date().toISOString() } };
  } catch {
    return { status: 503, data: { message: 'Chưa đọc được bản sao Parquet. Kiểm tra đường dẫn và PyArrow trên máy chạy Vite.' } };
  }
}

export function dashboardApi(env = process.env) {
  const handlers = {
    '/api/cluster': async () => ({ status: 200, data: await cluster(env) }),
    '/api/spark': () => sparkApplication(env),
    '/api/stream': (query) => {
      if (!env.BDWF_STREAM_RUN) return { status: 501, data: { message: 'Đặt BDWF_STREAM_RUN trên node-1 để đọc lượt Kafka đang chạy.' } };
      const station = query.get('station') ?? '';
      if (!/^[A-Za-z0-9_-]{1,40}$/.test(station)) return { status: 400, data: { message: 'Mã trạm không hợp lệ.' } };
      return getOutput(env, 'stream', [resolve(root, env.BDWF_STREAM_RUN), station]);
    },
    '/api/batch-output': (query) => {
      if (!env.BDWF_BATCH_FILE || !env.BDWF_BATCH_RECORD || query.get('run') !== env.BDWF_BATCH_RECORD) {
        return { status: 501, data: { message: 'Lượt E5 này có đường dẫn HDFS nhưng chưa có bản sao Parquet được cấu hình.' } };
      }
      const match = /^\w+_h\d+_l(\d+)$/.exec(env.BDWF_BATCH_MODEL ?? 'A_h8_l96');
      if (!match) return { status: 503, data: { message: 'BDWF_BATCH_MODEL không hợp lệ.' } };
      return getOutput(env, 'batch', [resolve(root, env.BDWF_BATCH_FILE), match[1],
        env.BDWF_BATCH_STATS ? resolve(root, env.BDWF_BATCH_STATS) : '']);
    },
  };

  return { name: 'bdwf-dashboard-api', configureServer(server) {
    server.middlewares.use(async (request, response, next) => {
      const url = new URL(request.url, 'http://localhost');
      const handler = Object.hasOwn(handlers, url.pathname) ? handlers[url.pathname] : null;
      if (!handler) return next();
      response.setHeader('Content-Type', 'application/json; charset=utf-8');
      response.setHeader('Cache-Control', 'no-store');
      if (request.method !== 'GET') {
        response.statusCode = 405;
        response.setHeader('Allow', 'GET');
        return response.end(JSON.stringify({ message: 'Chỉ hỗ trợ đọc dữ liệu.' }));
      }
      try {
        const result = await handler(url.searchParams);
        response.statusCode = result.status;
        response.end(JSON.stringify(result.data));
      } catch {
        response.statusCode = 503;
        response.end(JSON.stringify({ message: 'Nguồn dữ liệu chưa sẵn sàng.' }));
      }
    });
  } };
}
