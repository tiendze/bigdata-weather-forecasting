import { spawn } from 'node:child_process';
import { resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('../', import.meta.url));
const program = fileURLToPath(new URL('./weather_inference.py', import.meta.url));
const routes = {
  '/api/weather/options': ['GET', 'options'],
  '/api/weather/forecast': ['POST', 'forecast'],
  '/api/weather/observations': ['POST', 'verify'],
};

class WeatherRequestError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

function forecastWorker(env, logger) {
  const pending = new Map();
  let child;
  let sequence = 0;

  function stop(current, reason) {
    if (current !== child) return;
    child = undefined;
    current.kill();
    for (const { reject, timer } of pending.values()) {
      clearTimeout(timer);
      reject(reason);
    }
    pending.clear();
  }

  function start() {
    const args = [program, '--data', resolve(root, env.BDWF_FORECAST_DATA || 'data/vn_3h'),
      '--checkpoints', resolve(root, env.BDWF_FORECAST_CHECKPOINTS || 'checkpoints'),
      '--metadata', resolve(root, env.BDWF_FORECAST_METADATA || 'data/ghcnh-station-list.csv')];
    const current = spawn(env.BDWF_PYTHON || 'python', args, {
      cwd: root, env, stdio: ['pipe', 'pipe', 'pipe'], windowsHide: true,
    });
    child = current;
    const failed = () => stop(current, new WeatherRequestError(503, 'Không mở được worker dự báo. Kiểm tra BDWF_PYTHON và log Vite.'));
    current.on('error', failed);
    current.on('exit', failed);
    current.stdin.on('error', failed);
    current.stderr.on('data', (chunk) => logger.warn(chunk.toString('utf8').trimEnd()));
    createInterface({ input: current.stdout, crlfDelay: Infinity }).on('line', (line) => {
      if (child !== current) return;
      try {
        const { id, status, data } = JSON.parse(line);
        const job = pending.get(id);
        if (!job) return;
        pending.delete(id);
        clearTimeout(job.timer);
        job.resolve({ status, data });
      } catch {
        failed();
      }
    });
    return current;
  }

  return {
    call(action, data) {
      if (pending.size >= 3) throw new WeatherRequestError(429, 'Máy đang xử lý dự báo khác. Vui lòng thử lại.');
      const current = child ?? start();
      return new Promise((resolve, reject) => {
        const id = ++sequence;
        const timer = setTimeout(() => {
          stop(current, new WeatherRequestError(504, 'Worker vượt quá thời gian chờ 30 giây.'));
        }, 30000);
        pending.set(id, { resolve, reject, timer });
        current.stdin.write(JSON.stringify({ id, action, data }) + '\n');
      });
    },
    close() {
      if (child) stop(child, new WeatherRequestError(503, 'Dashboard đang dừng.'));
    },
  };
}

async function readRequest(request) {
  if (request.headers['content-type']?.split(';')[0].trim() !== 'application/json') {
    throw new WeatherRequestError(415, 'Cần gửi yêu cầu JSON.');
  }
  let size = 0;
  const chunks = [];
  for await (const chunk of request) {
    size += chunk.length;
    if (size <= 4096) chunks.push(chunk);
  }
  if (size > 4096) throw new WeatherRequestError(413, 'Yêu cầu dự báo quá lớn.');
  try {
    const data = JSON.parse(Buffer.concat(chunks).toString('utf8'));
    if (data && typeof data === 'object' && !Array.isArray(data)) return data;
  } catch {
    // Invalid JSON and other body shapes share a client-facing error.
  }
  throw new WeatherRequestError(400, 'Yêu cầu dự báo phải là một đối tượng JSON hợp lệ.');
}

export function weatherApi(env = process.env) {
  let worker;
  return { name: 'bdwf-weather-api', configureServer(server) {
    worker = forecastWorker(env, server.config.logger);
    server.middlewares.use(async (request, response, next) => {
      const url = new URL(request.url, `http://${request.headers.host || 'localhost'}`);
      const route = Object.hasOwn(routes, url.pathname) ? routes[url.pathname] : null;
      if (!route) return next();
      const [method, action] = route;
      response.setHeader('Content-Type', 'application/json; charset=utf-8');
      response.setHeader('Cache-Control', 'no-store');
      try {
        if (request.method !== method) {
          response.setHeader('Allow', method);
          throw new WeatherRequestError(405, 'Phương thức yêu cầu không được hỗ trợ.');
        }
        if (method === 'POST' && request.headers.origin && request.headers.origin !== url.origin) {
          throw new WeatherRequestError(403, 'Yêu cầu phải xuất phát từ dashboard này.');
        }
        const { status, data } = await worker.call(action, method === 'POST' ? await readRequest(request) : {});
        response.statusCode = status;
        response.end(JSON.stringify(data));
      } catch (error) {
        response.statusCode = error.status || 503;
        response.end(JSON.stringify({ message: error.status ? error.message : 'Worker dự báo chưa sẵn sàng.' }));
      }
    });
    server.httpServer?.once('close', () => worker.close());
  }, closeBundle() {
    worker?.close();
  } };
}
