import { useEffect, useId, useRef, useState } from 'react';
import { fixed, number, utc } from './data';
import { Empty } from './ui';

const clock = new Intl.DateTimeFormat('vi-VN', { timeZone: 'UTC', day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit' });

export function LineChart({ points, lines, unit, description, height = 245, formatTime, detail,
  minimum = -Infinity, maximum = Infinity, fixedDomain = false, showLegend = true, fillArea = false, timeZoneLabel = 'UTC', decimals = 2, issued,
  highlightRange, referenceAt, crosshair = false, formatTooltipTime = utc }) {
  const element = useRef(null);
  const areaId = useId();
  const [width, setWidth] = useState(620);
  const [hover, setHover] = useState(null);
  const hasValues = points.some((point) => lines.some(({ key }) => Number.isFinite(point[key])));
  useEffect(() => {
    const node = element.current;
    const observer = new ResizeObserver(([entry]) => setWidth(Math.max(220, entry.contentRect.width)));
    observer.observe(node);
    return () => observer.disconnect();
  }, [hasValues]);
  const values = points.flatMap((point) => lines.map(({ key }) => point[key])).filter(Number.isFinite);
  if (!values.length) return <div ref={element}><Empty>Chưa có điểm hợp lệ cho biểu đồ.</Empty></div>;

  const bounds = [Math.min(...values), Math.max(...values)];
  const padding = Math.max(0.02, (bounds[1] - bounds[0]) * 0.12);
  const stepHint = Math.max(.01, (bounds[1] - bounds[0] + 2 * padding) / 4);
  const power = 10 ** Math.floor(Math.log10(stepHint));
  const tick = [1, 2, 2.5, 5, 10].find((step) => step * power >= stepHint) * power;
  const low = fixedDomain ? minimum : Math.max(minimum, Math.floor((bounds[0] - padding) / tick) * tick);
  const high = fixedDomain ? maximum : Math.min(maximum, Math.ceil((bounds[1] + padding) / tick) * tick);
  const ticks = fixedDomain
    ? Array.from({ length: 5 }, (_, i) => low + i * (high - low) / 4)
    : Array.from({ length: Math.max(1, 1 + Math.round((high - low) / tick)) }, (_, i) => low + i * tick).filter((value) => value <= high + tick / 100);
  const [left, right, top, bottom] = [49, width - 17, 25, height - 34];
  const time = points.map((point) => Date.parse(point.at));
  const duration = Math.max(time.at(-1) - time[0], 1);
  const xAt = (timestamp) => left + (timestamp - time[0]) / duration * (right - left);
  const x = (index) => points.length === 1 ? (left + right) / 2 : xAt(time[index]);
  const y = (value) => bottom - (value - low) / (high - low) * (bottom - top);
  const selected = Number.isInteger(hover) ? Math.min(points.length - 1, hover) : null;
  const sample = selected === null ? null : points[selected];
  const steps = Math.min(width > 600 ? 5 : 3, points.length);
  const labels = Array.from({ length: steps }, (_, i) => Math.round(i * (points.length - 1) / Math.max(1, steps - 1)));
  const issueTime = Date.parse(issued);
  const boundary = issueTime >= time[0] && issueTime < time.at(-1) ? xAt(issueTime) : null;
  const forecastStart = Number.isFinite(issueTime) ? issueTime : time[0];
  const isHighlighted = highlightRange && time.some((at) => at >= highlightRange.start && at < highlightRange.end && at >= forecastStart);
  const rangeStart = isHighlighted ? xAt(Math.max(time[0], highlightRange.start, forecastStart)) : right;
  const rangeEnd = isHighlighted ? Math.min(right, xAt(highlightRange.end)) : left;
  const rangeWidth = isHighlighted ? Math.max(5, rangeEnd - rangeStart) : 0;
  const sampleLines = crosshair && sample ? lines.filter(({ key }) => Number.isFinite(sample[key])) : lines;
  const sampleLine = sampleLines.find(({ emphasis }) => emphasis) ?? sampleLines[0];
  const reference = referenceAt ? points.findIndex(({ at }) => at === referenceAt) : -1;

  function choose(event) {
    const rect = event.currentTarget.getBoundingClientRect();
    const position = (event.clientX - rect.left) * width / rect.width;
    const nearest = points.reduce((best, _, i) => Math.abs(x(i) - position) < Math.abs(x(best) - position) ? i : best, 0);
    setHover(nearest);
  }

  return <div className="line-chart" ref={element}>
    {showLegend && <div className="chart-legend">{lines.map((line) => <span key={line.key} style={{ '--line-color': line.color }}><i className={line.dashed ? 'dashed' : ''} />{line.name}</span>)}</div>}
    <svg className="chart-svg" role="img" aria-label={description} tabIndex="0" width="100%" height={height} viewBox={`0 0 ${width} ${height}`} preserveAspectRatio="none"
      onPointerMove={choose} onPointerLeave={() => setHover(null)} onBlur={() => setHover(null)}
      onKeyDown={(event) => { if (event.key === 'ArrowLeft' || event.key === 'ArrowRight') {
        event.preventDefault(); setHover(Math.max(0, Math.min(points.length - 1, (selected ?? 0) + (event.key === 'ArrowLeft' ? -1 : 1))));
      } }}>
      {fillArea && <defs><linearGradient id={areaId} x2="0" y2="1">
        <stop stopColor={lines[0].color} stopOpacity=".22" /><stop offset="1" stopColor={lines[0].color} stopOpacity=".02" />
      </linearGradient></defs>}
      {boundary !== null && <g aria-hidden="true">
        <rect x={boundary} y={top} width={right - boundary} height={bottom - top} fill="var(--forecast)" opacity=".08" />
        <line x1={boundary} x2={boundary} y1={top} y2={bottom} className="chart-cursor" />
        <text x={boundary} y={14} textAnchor="middle">Phát dự báo</text>
      </g>}
      {rangeWidth > 0 && <rect className="chart-highlight-range" aria-hidden="true"
        x={Math.min(rangeStart, right - rangeWidth)} y={top} width={rangeWidth} height={bottom - top} fill="var(--forecast)" opacity=".19" />}
      <text className="chart-unit" x={left - 8} y={13} textAnchor="end">{unit}</text>
      {ticks.map((value, i) => {
        return <g key={i}><line className="chart-grid" x1={left} x2={right} y1={y(value)} y2={y(value)} />
          <text x={left - 8} y={y(value) + 4} textAnchor="end">{number(value, high - low < 2 ? 2 : 1)}</text></g>;
      })}
      {labels.map((i, index) => <text key={i} x={x(i)} y={bottom + 22} textAnchor={index === 0 ? 'start' : index === labels.length - 1 ? 'end' : 'middle'}>
        {formatTime ? formatTime(points[i]) : clock.format(new Date(points[i].at))}
      </text>)}
      {timeZoneLabel && <text className="chart-unit" x={right} y={height - 1} textAnchor="end">{timeZoneLabel}</text>}
      {reference >= 0 && reference !== selected && <line className="chart-time-reference" data-at={referenceAt}
        x1={x(reference)} x2={x(reference)} y1={top} y2={bottom} />}
      {sample && <line className="chart-cursor" x1={x(selected)} x2={x(selected)} y1={top} y2={bottom} />}
      {crosshair && sample && sampleLine && <line className="chart-cursor" x1={left} x2={right}
        y1={y(sample[sampleLine.key])} y2={y(sample[sampleLine.key])} />}
      {lines.map((line) => {
        let drawing = false;
        const path = points.map((point, i) => {
          if (!Number.isFinite(point[line.key])) { drawing = false; return ''; }
          const command = drawing ? 'L' : 'M';
          drawing = true;
          return `${command}${x(i)} ${y(point[line.key])}`;
        }).join(' ');
        const area = fillArea && line === lines[0] && points.length > 1 && points.every((point) => Number.isFinite(point[line.key]));
        return <g key={line.key}>{area && <path d={`${path} L${x(points.length - 1)} ${bottom} H${x(0)} Z`} fill={`url(#${areaId})`} />}
          <path d={path} fill="none" stroke={line.color} strokeWidth="2.5" strokeDasharray={line.dashed ? '7 5' : undefined} vectorEffect="non-scaling-stroke" />
          {[...new Set([points.length - 1, selected, reference])].map((i) => {
            if (i === null || i < 0 || !Number.isFinite(points[i][line.key])) return null;
            const emphasized = line.emphasis && (i === points.length - 1 || i === reference);
            return <g key={points[i].at} className={emphasized ? 'latest-point' : undefined}>
              {emphasized && <circle cx={x(i)} cy={y(points[i][line.key])} r="8" fill={line.color} fillOpacity=".17" stroke={line.color} strokeOpacity=".6" />}
              <circle cx={x(i)} cy={y(points[i][line.key])} r={emphasized ? 4.6 : 3.8} fill={line.color} stroke="var(--surface)" strokeWidth="1.2" />
            </g>;
          })}</g>;
      })}
    </svg>
    {sample && <div className="chart-tooltip" style={{ left: x(selected) > width / 2 ? Math.max(0, x(selected) - 220) : x(selected) + 12 }} role="status">
      <strong>{formatTooltipTime(sample.at)}</strong>
      {sampleLines.map((line) => <span key={line.key}><i style={{ background: line.color }} />{line.name} <b>{fixed(sample[line.key], decimals)} {Number.isFinite(sample[line.key]) ? unit : ''}</b></span>)}
      {detail && <small>{detail(sample)}</small>}
    </div>}
  </div>;
}
