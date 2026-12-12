import { archive } from './data';
import { Icon } from './ui';
import issPhoto from './assets/iss-philippine-sea.webp';
import './home.css';

const photoSource = 'https://science.nasa.gov/earth/earth-observatory/cloudscape-over-the-philippine-sea-89100/';

const destinations = [
  {
    href: '#weather',
    icon: 'weather',
    name: 'Weather Forecast',
    description: 'Xem dự báo từng trạm, theo dõi diễn biến theo giờ và so sánh các mô hình.',
  },
  {
    href: '#cluster',
    icon: 'server',
    name: 'Cluster Monitoring',
    description: 'Quan sát cụm ba máy, dung lượng HDFS và tài nguyên từng node.',
  },
  {
    href: '#stream',
    icon: 'radio',
    name: 'Streaming Forecast',
    description: 'Theo dõi dự báo cập nhật khi quan trắc lịch sử được phát lại qua Kafka.',
  },
];

export function Home() {
  return <>
    <section className="home-hero" aria-labelledby="home-title">
      <div className="home-intro">
        <p className="home-eyebrow">Dự báo thời tiết theo trạm</p>
        <h1 id="home-title" lang="en">Weather <span>Intelligence</span></h1>
        <p className="home-summary">Theo dõi diễn biến thời tiết tại Việt Nam qua dự báo từ dữ liệu quan trắc NOAA GHCNh.</p>
        <a className="primary home-cta" href="#weather">Khám phá dự báo <Icon name="arrow" size={19} /></a>
      </div>
      <figure className="home-photo">
        <img src={issPhoto} width="1900" height="1264" fetchPriority="high"
          alt="Mây và ánh sáng phản chiếu trên biển Philippines, nhìn từ Trạm Vũ trụ Quốc tế" />
        <figcaption>
          <span>Biển Philippines nhìn từ ISS</span>
          <a href={photoSource} target="_blank" rel="noreferrer">
            NASA · <time dateTime="2016-06-25">25/06/2016</time> <Icon name="external" size={14} />
          </a>
        </figcaption>
      </figure>
    </section>
    <dl className="home-coverage" aria-label="Phạm vi dự báo">
      <div><dt>Trạm quan trắc tại Việt Nam</dt><dd>{archive.stations.length}</dd></div>
      <div><dt>Khoảng dự báo tùy mô hình</dt><dd>1, 2, 5, 7 <span>ngày</span></dd></div>
      <div><dt>Bước thời gian dự báo</dt><dd>{archive.dataset.hours} <span>giờ</span></dd></div>
    </dl>
    <section className="home-destinations" aria-labelledby="home-destinations-title">
      <h2 id="home-destinations-title">Khám phá<br /> BDWF</h2>
      <ul>
        {destinations.map(({ href, icon, name, description }) => (
          <li key={href}>
            <a href={href}>
              <span className="home-destination-icon"><Icon name={icon} size={23} /></span>
              <span className="home-destination-copy"><strong lang="en">{name}</strong><span>{description}</span></span>
              <span className="home-destination-arrow"><Icon name="arrow" size={20} /></span>
            </a>
          </li>
        ))}
      </ul>
    </section>
  </>;
}
