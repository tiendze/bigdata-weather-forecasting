import { Icon } from './ui';
import hadoop from './assets/hadoop.jpg';
import kafka from './assets/kafka.png';
import spark from './assets/spark.svg';
import pytorch from './assets/pytorch.png';

const images = {
  hdfs: [hadoop, 'light'],
  kafka: [kafka, 'light'],
  spark: [spark, ''],
  forecast: [pytorch, ''],
};

export function TechnologyMark({ name, icon, size = 20 }) {
  const mark = images[name];
  if (!mark) return <Icon name={icon} size={size} />;
  return <span className={`technology-mark ${name} ${mark[1]}`} aria-hidden="true"><img src={mark[0]} alt="" /></span>;
}
