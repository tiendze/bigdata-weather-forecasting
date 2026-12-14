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
    description: 'Chọn trạm để xem nhiệt độ, độ ẩm và các biến thời tiết khác. Đặt hai mô hình cạnh nhau để so sánh dự báo.',
  },
  {
    href: '#cluster',
    icon: 'server',
    name: 'Cluster Monitoring',
    description: 'Theo dõi trạng thái cụm ba máy, dung lượng HDFS và tài nguyên của từng node.',
  },
  {
    href: '#stream',
    icon: 'radio',
    name: 'Streaming Forecast',
    description: 'Xem dự báo cập nhật khi quan trắc lịch sử được phát lại, rồi đối chiếu với số đo tại trạm.',
  },
];

export function Home() {
  return <>
    <section className="home-hero" aria-labelledby="home-title">
      <img className="home-hero-image" src={issPhoto} width="1900" height="1264" fetchPriority="high"
        alt="Mây dông và ánh nắng trên biển Philippines, nhìn từ Trạm Vũ trụ Quốc tế" />
      <div className="home-intro">
        <p className="home-eyebrow">Dự báo thời tiết theo trạm tại Việt Nam</p>
        <h1 id="home-title" lang="en">Weather <span>Intelligence</span></h1>
        <p className="home-summary">Khám phá diễn biến nhiệt độ, độ ẩm và gió từ dữ liệu quan trắc NOAA GHCNh.</p>
        <a className="home-cta" href="#weather">Khám phá dự báo <Icon name="arrow" size={19} /></a>
      </div>
      <div className="home-hero-footer">
        <dl className="home-coverage" aria-label="Phạm vi dự báo">
          <div><dt>Trạm tại Việt Nam</dt><dd>{archive.stations.length}</dd></div>
          <div><dt>Khoảng dự báo</dt><dd>1 / 2 / 5 / 7 <span>ngày</span></dd></div>
          <div><dt>Bước thời gian</dt><dd>{archive.dataset.hours} <span>giờ</span></dd></div>
        </dl>
        <p className="home-photo-credit">
          <span>Biển Philippines nhìn từ ISS</span>
          <a href={photoSource} target="_blank" rel="noreferrer">
            NASA Earth Observatory · <time dateTime="2016-06-25">25/06/2016</time> <Icon name="external" size={13} />
          </a>
        </p>
      </div>
    </section>
    <section className="home-destinations" aria-labelledby="home-destinations-title">
      <h2 id="home-destinations-title">Khám phá BDWF</h2>
      <ul>
        {destinations.map(({ href, icon, name, description }) => (
          <li key={href}>
            <a href={href}>
              <span className="home-destination-icon"><Icon name={icon} size={23} /></span>
              <h3 lang="en">{name}</h3>
              <p>{description}</p>
              <span className="home-destination-arrow"><Icon name="arrow" size={20} /></span>
            </a>
          </li>
        ))}
      </ul>
    </section>
  </>;
}
