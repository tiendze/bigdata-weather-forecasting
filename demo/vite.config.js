import { fileURLToPath } from 'node:url';
import { defineConfig, loadEnv } from 'vite';
import { dashboardApi } from './server.js';
import { weatherApi } from './weather-server.js';

const demoDir = fileURLToPath(new URL('.', import.meta.url));

export default defineConfig(({ mode }) => {
  const local = loadEnv(mode, demoDir, ['BDWF_PYTHON', 'BDWF_FORECAST_']);
  const windowsPython = process.platform === 'win32' ? local.BDWF_PYTHON_WINDOWS : undefined;
  const weatherEnv = { ...process.env, ...local,
    BDWF_PYTHON: process.env.BDWF_PYTHON || windowsPython || local.BDWF_PYTHON || 'python',
  };

  return {
    cacheDir: '.vite-cache',
    server: { host: '127.0.0.1' },
    preview: { host: '127.0.0.1' },
    plugins: [dashboardApi(), weatherApi(weatherEnv)],
  };
});
