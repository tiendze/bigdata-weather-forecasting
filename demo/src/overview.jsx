import { useState } from 'react';
import { archive, fixed, number } from './data';
import { Details, Dialog, Icon, Source } from './ui';
import { TechnologyMark } from './technology';
import hero from './assets/iss-philippine-sea.webp';

const training = [
  { mark: 'noaa', icon: 'radio', name: 'NOAA GHCNh',
    detail: 'Tệp quan trắc GHCNh theo trạm và năm được tải theo manifest rồi đưa vào HDFS.', source: 'src/bdwf/ingest/ghcnh_ingest.py' },
  { mark: 'hdfs', icon: 'database', name: 'Hadoop HDFS',
    detail: 'NameNode quản lý metadata. Ba DataNode lưu block trên ba máy tính vật lý.', source: 'docs/architecture.md' },
  { mark: 'spark', icon: 'spark', name: 'Apache Spark', note: 'Lưới đặc trưng',
    detail: 'Spark kiểm tra chất lượng, dựng lưới thời gian, tạo mask và tính thống kê chuẩn hóa.', source: 'src/bdwf/spark/build_dataset.py' },
  { mark: 'forecast', icon: 'cpu', name: 'PyTorch Training', note: 'Offline trên GPU',
    detail: 'Tập đặc trưng được xuất để huấn luyện và đánh giá PyTorch ngoài cụm Spark.', source: 'src/bdwf/ml/run_vn.py' },
  { mark: 'checkpoint', icon: 'file', name: 'Model Checkpoint', note: 'TorchScript',
    detail: 'Checkpoint và cấu hình được đưa về HDFS. Batch và Streaming nạp checkpoint đã huấn luyện để chạy dự báo trên CPU.', source: 'docs/architecture.md#6-vòng-đời-mô-hình-huấn-luyện-ngoài-cụm-dự-báo-trong-cụm' },
];

const inference = [
  { name: 'Dự báo theo lô', mark: 'hdfs', icon: 'database', input: 'Cửa sổ HDFS', runtime: 'Spark · PyTorch' },
  { route: 'stream', name: 'Streaming Forecast', mark: 'kafka', icon: 'radio', input: 'Quan trắc replay', runtime: 'Spark Structured Streaming · PyTorch' },
];

function SystemPipeline({ onSelect }) {
  return <div className="pipeline" role="group" aria-label="Luồng huấn luyện và suy luận" aria-describedby="pipeline-description">
    <p id="pipeline-description" className="pipeline-description">Spark tạo tập đặc trưng từ quan trắc. PyTorch huấn luyện offline để xuất checkpoint.
      Batch dùng cửa sổ từ HDFS và Streaming dùng quan trắc phát lại qua Kafka. Cả hai nhánh nạp checkpoint để dự báo.</p>
    <ol className="pipeline-training" aria-label="Luồng tạo checkpoint">
      {training.map((step, index) => <li key={step.mark}>
        <button type="button" className={`pipeline-stage ${step.mark}`} aria-haspopup="dialog" onClick={() => onSelect(step)}>
          <span className="pipeline-mark"><TechnologyMark name={step.mark} icon={step.icon} size={25} /></span>
          <strong lang="en">{step.name}</strong>{step.note && <small>{step.note}</small>}
        </button>
        {index < training.length - 1 && <svg className="pipeline-arrow" aria-hidden="true" viewBox="0 0 100 12" preserveAspectRatio="none">
          <path d="M1 6h96m-4-3 4 3-4 3" />
        </svg>}
      </li>)}
    </ol>
    <div className="pipeline-bridge" aria-hidden="true">
      <svg viewBox="0 0 1000 38" preserveAspectRatio="none">
        <path className="checkpoint-route" d="M900 2v5q0 8-8 8H336q-8 0-8 8v12 M843 15q-8 0-8 8v12" />
        <path d="m324 31 4 4 4-4m499 0 4 4 4-4" />
      </svg>
      <span>Nạp checkpoint</span>
    </div>
    <div className="pipeline-lanes" role="group" aria-label="Nhánh suy luận">
      {inference.map(({ route, name, mark, icon, input, runtime }) => <div className="pipeline-lane" key={mark}>
        <span className="pipeline-input"><span className="pipeline-mark"><TechnologyMark name={mark} icon={icon} size={22} /></span>{input}</span>
        <Icon name="arrow" size={17} />
        {route
          ? <a href={`#${route}`} className="pipeline-link" lang="en"><span><strong>{name}</strong><small>{runtime}</small></span><Icon name="arrow" size={17} /></a>
          : <div className="pipeline-link"><span><strong>{name}</strong><small>{runtime}</small></span></div>}
      </div>)}
    </div>
  </div>;
}

export function Overview() {
  const [active, setActive] = useState(null);
  const { cluster, highlights, stations } = archive;
  return <>
    <section className="hero" aria-labelledby="overview-title">
      <img src={hero} alt="" fetchPriority="high" />
      <div className="hero-copy">
        <h1 id="overview-title"><span>BDWF</span>Weather<br />Intelligence</h1>
        <p>Hệ thống dự báo thời tiết trên dữ liệu lớn.</p>
        <a href="#cluster" className="primary">Bắt đầu demo <Icon name="arrow" size={18} /></a>
      </div>
      <a className="hero-credit" href="https://science.nasa.gov/earth/earth-observatory/cloudscape-over-the-philippine-sea-89100/"
        target="_blank" rel="noreferrer">Ảnh minh họa · NASA ISS · 25/06/2016</a>
    </section>
    <dl className="overview-stats">
      <div><dt>Máy tính vật lý</dt><dd>{number(cluster.nodes.length)}</dd></div>
      <div><dt>Dữ liệu benchmark HDFS</dt><dd>{number(cluster.storage.bytes / 1e9)} <small>GB</small></dd></div>
      <div><dt>Trạm quan trắc Việt Nam</dt><dd>{number(stations.length)}</dd></div>
      <div><dt>Biến thể mô hình</dt><dd>{number(highlights.models)}</dd></div>
    </dl>
    <section className="architecture" aria-labelledby="architecture-title">
      <header className="section-heading"><h2 id="architecture-title" lang="en">System Pipeline</h2></header>
      <SystemPipeline onSelect={setActive} />
      <Details label="Nguồn số liệu">
        <p>{fixed(cluster.storage.bytes / 1e9)} GB trên HDFS, gồm {number(cluster.storage.files)} tệp benchmark. Bảy cấu hình mô hình gồm hai baseline và năm biến thể Proposed.</p>
        <div className="link-list">
          <Source path="docs/architecture.md">Kiến trúc cụm ba máy</Source>
          <Source path={cluster.storage.source} at={cluster.storage.at}>Phân bố HDFS</Source>
          <Source path="results/pipeline/build/20261031T072001Z_112990b.json">Tập Việt Nam</Source>
          <Source path="results/models/vietnam/summary/model_comparison.csv">So sánh mô hình Việt Nam</Source>
          <Source path="results/benchmarks/E5/summary.csv">E5 Batch</Source>
          <Source path="results/benchmarks/E7/summary.csv">E7 Streaming</Source>
          <Source path="results/benchmarks/E8/summary.csv">E8 Spark và MapReduce trên YARN</Source>
          <Source path="results/benchmarks/X3/summary.csv">X3 California</Source>
        </div>
      </Details>
    </section>
    {active && <Dialog title={active.name} onClose={() => setActive(null)}>
      <p>{active.detail}</p><div className="link-list"><Source path={active.source}>Mã nguồn và kiến trúc</Source></div>
    </Dialog>}
  </>;
}
