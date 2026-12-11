import { defineConfig } from 'vite';

async function fetchJson(url) {
  const response = await fetch(url, { signal: AbortSignal.timeout(1800), redirect: 'error' });
  if (!response.ok) throw new Error(`HTTP ${response.status}`);
  return response.json();
}

function readCluster() {
  return {
    name: 'bdwf-cluster-status',
    configureServer(server) {
      server.middlewares.use('/api/cluster', async (request, response) => {
        response.setHeader('Content-Type', 'application/json');
        response.setHeader('Cache-Control', 'no-store');
        if (request.method !== 'GET') {
          response.statusCode = 405;
          response.setHeader('Allow', 'GET');
          response.end(JSON.stringify({ error: 'Phương thức không hỗ trợ' }));
          return;
        }

        const [hdfs, spark] = await Promise.all([
          fetchJson('http://127.0.0.1:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystem')
            .then(({ beans }) => {
              const bean = beans[0];
              const metrics = { nodes: bean.NumLiveDataNodes, used: bean.CapacityUsed, total: bean.CapacityTotal };
              return Object.values(metrics).every(Number.isFinite) ? metrics : null;
            }).catch(() => null),
          fetchJson('http://127.0.0.1:8080/json/')
            .then((data) => {
              const workers = new Map();
              for (const worker of data.workers) {
                const previous = workers.get(worker.host);
                if (!previous || previous.state !== 'ALIVE') workers.set(worker.host, {
                  host: worker.host, state: worker.state, cores: worker.cores, memory: worker.memory,
                });
              }
              return { workers: [...workers.values()] };
            }).catch(() => null),
        ]);

        response.end(JSON.stringify({ hdfs, spark, checkedAt: new Date().toISOString() }));
      });
    },
  };
}

export default defineConfig({
  cacheDir: '.vite-cache',
  server: { host: '127.0.0.1' },
  plugins: [readCluster()],
});
