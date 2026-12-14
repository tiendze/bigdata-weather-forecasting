# Nguồn hình ảnh và bản đồ BDWF

Các asset hiển thị mặc định được đóng gói trong ứng dụng. Liên kết nguồn chỉ mở khi người dùng chọn xem tài liệu.

## Ảnh chụp

| Tệp | Tác giả và thời điểm | Nguồn và quyền sử dụng |
|---|---|---|
| `src/assets/iss-philippine-sea.webp` | Phi hành đoàn ISS Expedition 48 chụp ngày 25/06/2016. ISS Crew Earth Observations Facility và Earth Science and Remote Sensing Unit, NASA Johnson Space Center cung cấp ảnh ISS048-E-10018. | [Cloudscape Over the Philippine Sea](https://science.nasa.gov/earth/earth-observatory/cloudscape-over-the-philippine-sea-89100/). [Hướng dẫn NASA](https://www.nasa.gov/nasa-brand-center/images-and-media/) cho phép dùng tư liệu NASA để minh họa giáo dục hoặc cung cấp thông tin theo các điều kiện nêu tại nguồn. BDWF giảm kích thước, mã hóa WebP và phủ lớp tối bằng CSS. |

Trang Home dùng ảnh ISS làm nền toàn chiều rộng khu vực nội dung. Tệp WebP 1900 × 1264 được đóng gói trong ứng dụng. Hai lớp gradient CSS giữ chữ dễ đọc trên ảnh. Dữ liệu dự báo theo trạm đến từ NOAA GHCNh.

## Bản đồ

- `src/assets/station-basemap.json` được cắt và giản lược từ [Natural Earth Vector v5.1.2](https://github.com/nvkelso/natural-earth-vector/tree/v5.1.2/geojson), gồm land, minor islands, populated places và Admin 0 boundary lines land ở tỷ lệ 1:10m. Tác giả là Natural Earth và cộng đồng đóng góp. Các lớp [thuộc phạm vi công cộng](https://www.naturalearthdata.com/about/). Ranh giới đất liền theo cách thể hiện [de facto của Natural Earth](https://www.naturalearthdata.com/about/disputed-boundaries-policy/).
- Lớp đảo nhỏ giữ đường bờ trong phạm vi dữ liệu. Nhãn [Hoàng Sa](https://www.getty.edu/vow/TGNFullDisplay?english=Y&find=&nation=&place=&subjectid=7001751) và [Trường Sa](https://marineregions.org/gazetteer.php?id=8604&p=details) đặt tại tọa độ tham chiếu địa lý. Bản đồ định vị trạm dùng ranh giới đất liền, đường bờ và nhãn địa danh. Phạm vi này không bao gồm lớp phân định biển.
- Tọa độ, tên và cao độ của 22 điểm trạm đến từ metadata [NOAA GHCNh](https://www.ncei.noaa.gov/products/global-historical-climatology-network-hourly), đối chiếu với tập Việt Nam trong repo.

Tái tạo bản đồ bằng `python demo/export_map.py <thư-mục-nguồn>` từ gốc repo. Dùng các GeoJSON dưới tag v5.1.2 với tên đầu vào sau.

| Tên đầu vào | Tệp Natural Earth |
|---|---|
| `ne-land.json` | `ne_10m_land.geojson` |
| `ne-islands.json` | `ne_10m_minor_islands.geojson` |
| `ne-boundary.json` | `ne_10m_admin_0_boundary_lines_land.geojson` |
| `ne-places.json` | `ne_10m_populated_places.geojson` |

## Biểu tượng và nhãn hiệu

| Tệp | Nguồn | Điều kiện sử dụng |
|---|---|---|
| `src/assets/hadoop.jpg` | [Apache Hadoop](https://hadoop.apache.org/hadoop-logo.jpg). Apache Software Foundation. | [Hướng dẫn nhãn hiệu Apache](https://www.apache.org/foundation/marks/) |
| `src/assets/spark.svg` | [Apache Spark · logo nền tối](https://spark.apache.org/images/spark-logo-rev.svg). Apache Software Foundation. | [Apache Spark Trademark Guidelines](https://spark.apache.org/trademarks.html) |
| `src/assets/kafka.png` | [Apache Kafka](https://kafka.apache.org/logos/kafka_logo--simple.png). Apache Software Foundation. | [Apache Kafka Trademark](https://kafka.apache.org/community/trademark/) |
| `src/assets/pytorch.png` | [PyTorch Foundation Artwork · biểu tượng PyTorch](https://github.com/pytorch-fdn/artwork/tree/main/projects/PyTorch). | [PyTorch Brand Guidelines](https://pytorch.org/brand-guidelines/) và [Linux Foundation Trademark Usage](https://www.linuxfoundation.org/trademark-usage) |

Logo chỉ định danh phần mềm được dùng trong kiến trúc đồ án. Apache, Hadoop, Spark và Kafka là nhãn hiệu của Apache Software Foundation. PyTorch là nhãn hiệu của Linux Foundation. Các đơn vị này không tài trợ hay xác nhận BDWF.

Giao diện dùng tên nguồn NOAA GHCNh kèm biểu tượng quan trắc. [Quy định NOAA](https://www.noaa.gov/noaa-emblem-usage-and-licensing) áp dụng riêng cho logo và con dấu của cơ quan. Các icon nét và SVG laptop thuộc mã giao diện, với bộ nét tham khảo [Lucide · ISC](https://lucide.dev/license).
