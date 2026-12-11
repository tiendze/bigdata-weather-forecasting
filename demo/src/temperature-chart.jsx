import { useEffect, useRef } from 'react';

const dateLabel = new Intl.DateTimeFormat('vi-VN', { timeZone: 'UTC', day: '2-digit', month: '2-digit' });

function drawChart(canvas, points, range) {
  const { width, height } = canvas.getBoundingClientRect();
  if (width === 0 || height === 0) return;
  const scale = window.devicePixelRatio || 1;
  canvas.width = width * scale;
  canvas.height = height * scale;
  const ctx = canvas.getContext('2d');
  ctx.scale(scale, scale);
  const values = range.flatMap(({ actual, predicted }) => [actual, predicted]).filter(Number.isFinite);
  const step = Math.max(1, Math.ceil((Math.max(...values) - Math.min(...values)) / 5));
  const low = Math.floor(Math.min(...values) / step) * step;
  const high = Math.max(low + step, Math.ceil(Math.max(...values) / step) * step);
  const left = 40, right = width - 16, top = 14, bottom = height - 26;
  const x = (index) => left + index * (right - left) / (range.length - 1);
  const y = (value) => bottom - (value - low) * (bottom - top) / (high - low);
  ctx.font = '12px system-ui';
  ctx.fillStyle = '#627087';
  ctx.strokeStyle = '#e7edf5';

  for (let value = low; value <= high; value += step) {
    const position = y(value);
    ctx.beginPath(); ctx.moveTo(left, position); ctx.lineTo(right, position); ctx.stroke();
    ctx.fillText(`${value}°`, 2, position + 4);
  }

  const ticks = width < 500 ? 3 : 6;
  for (let tick = 0; tick < ticks; tick += 1) {
    const index = Math.round(tick * (range.length - 1) / (ticks - 1));
    const label = dateLabel.format(new Date(range[index].utc));
    const start = Math.min(x(index), right - ctx.measureText(label).width);
    ctx.fillText(label, start, height - 5);
  }

  for (const [field, color] of [['actual', '#078b87'], ['predicted', '#6949dc']]) {
    ctx.strokeStyle = color;
    ctx.fillStyle = color;
    ctx.lineWidth = 2.3;
    ctx.lineJoin = 'round';
    ctx.setLineDash(field === 'predicted' ? [7, 5] : []);
    ctx.beginPath();
    let drawing = false;
    for (const [index, point] of points.entries()) {
      if (!Number.isFinite(point[field])) { drawing = false; continue; }
      if (drawing) ctx.lineTo(x(index), y(point[field]));
      else ctx.moveTo(x(index), y(point[field]));
      drawing = true;
    }
    ctx.stroke();
    if (Number.isFinite(points.at(-1)[field])) {
      ctx.beginPath();
      ctx.arc(x(points.length - 1), y(points.at(-1)[field]), 4, 0, 2 * Math.PI);
      ctx.fill();
    }
  }
}

export function TemperatureChart({ points, range }) {
  const ref = useRef(null);
  useEffect(() => {
    const canvas = ref.current;
    const render = () => drawChart(canvas, points, range);
    render();
    const observer = new ResizeObserver(render);
    observer.observe(canvas);
    return () => observer.disconnect();
  }, [points, range]);

  return <canvas ref={ref} className="temperature-chart" role="img" aria-label="Biểu đồ nhiệt độ theo thời gian, đường liền cho quan trắc và đường đứt cho dự báo." />;
}
