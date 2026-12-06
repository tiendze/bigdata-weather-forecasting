# Quy tắc làm sạch GHCNh rút từ tài liệu NOAA (Phase 3, Task 1)

Yêu cầu: FR-PRO-1. Nguồn: ba PDF chính thức, tải ngày 2026-10-30 từ `https://www.ncei.noaa.gov/oa/global-historical-climatology-network/hourly/doc/`:

- **DOC** = `ghcnh_DOCUMENTATION.pdf` (GHCNh v1.1.0, cập nhật 2026-03-10, 18 trang). Trong bảng dưới "DOC tr.N" là trang vật lý N của file.
- **COL** = `ghcnh-columns.pdf` (bảng 329 cột v1.1.0, 10 trang bảng + 30 trang kiểu dữ liệu bị cắt).
- **SRC** = `ghcnh-source-list.pdf` (Bảng 6, danh sách mã nguồn, 15 trang có nội dung; tải thêm ngày 2026-10-30 theo đồng ý của người điều phối, vì DOC tr.18 trỏ sang file này).

Quy ước đánh dấu: **[PDF]** = tài liệu nói thẳng; **[Fixture]** = quan sát từ `tests/fixtures/ghcnh/GHCNh_SAMPLE_2023.psv` (1 trạm `VMM00048802` Sa Pa, 100 dòng, 2023-01-01 đến 2023-01-25), không phải quy tắc của NOAA; **[Suy luận]** = Claude suy ra, tài liệu không nói; **không có trong tài liệu** = đã tìm trong ba PDF mà không thấy.

Cách đọc PDF: máy host không có `pdftoppm` nên công cụ đọc trang PDF không chạy; Claude trích văn bản bằng `pdftotext -layout` rồi đọc theo từng trang. Riêng bảng SRC bị lệch dòng với `-layout` (số mã và tên nguồn rơi vào các dòng khác nhau), nên đối chiếu lại bằng `pdftotext -table` và `-raw`; các mã trích dưới đây theo hai chế độ này, khớp nhau. Bảng "Data Type" của COL khi trích văn bản bị lệch dòng so với tên cột (ví dụ hiện `LATITUDE` là `int`, `relative_humidity` và `visibility` là `string`), nên **không dùng** để suy kiểu dữ liệu; kiểu thật của Parquet sẽ do job khảo sát ghi (mục 7).

## 1. Cấu trúc cột (đối chiếu với fixture)

- **[PDF]** Mỗi dòng gồm định danh + thời điểm, rồi 53 biến, mỗi biến kèm 5 cột thuộc tính: `_Measurement_Code`, `_Quality_Code`, `_Report_Type`, `_Source_Code`, `_Source_Station_ID` (DOC tr.5-6). Tổng 329 cột (DOC tr.18; COL tr.1-10).
- **[Fixture]** Header PSV có đúng 329 cột; 11 cột đầu là `STATION, Station_name, DATE, Year, Month, Day, Hour, Minute, LATITUDE, LONGITUDE, ELEVATION`, khớp COL tr.1 (cột 1-11 của v1.1.0). 11 + 53 × 6 = 329.
- **[Fixture]** 8 biến của dự án đều có đủ các cột thuộc tính trong header: `temperature`, `dew_point_temperature`, `relative_humidity`, `sea_level_pressure`, `altimeter`, `wind_speed`, `wind_direction`, `visibility`. Trong COL: `temperature` cột 12, `dew_point_temperature` 18, `sea_level_pressure` 30, `wind_direction` 36, `wind_speed` 42, `relative_humidity` 60, `visibility` 132, `altimeter` 138 (cột đầu của mỗi nhóm 6 cột; COL tr.1, 2, 4, 5).

## 2. Thời gian (`DATE`)

- **[PDF]** Mỗi quan trắc gắn với một thời điểm ISO 8601, kèm `Year, Month, Day, Hour, Minute` "in Coordinated Universal Time (UTC)" (DOC tr.6). `DATE` ở dạng ISO, ví dụ `2024-01-01T02:00:00` (DOC tr.18).
- **[Fixture]** `DATE` có 19 ký tự, không có hậu tố múi giờ (`2023-01-01T00:00:00`); với cả 100 dòng, `DATE` bằng đúng `Year-Month-DayTHour:Minute:00` ghép từ các cột UTC.
- **[Suy luận]** Vì `DATE` trùng khớp từng dòng với các cột UTC, coi `DATE` là UTC. Tài liệu không nói riêng cho cột `DATE` rằng nó là UTC. Khi phân tích thành timestamp phải ép là UTC, không để Spark dùng múi giờ phiên.
- **[Fixture]** Mọi dòng có `Minute` = `00`; 100 dòng đầu rơi vào 00/06/12/18 UTC (4 mốc/ngày), không phải 8 mốc/ngày. Lưới 3 giờ của Task 3 sẽ có ô thiếu ở trạm này (mask).

## 3. Đơn vị và hệ số quy đổi (DOC tr.6-7, Bảng 1)

| Biến | Đơn vị NOAA ghi trong tài liệu | Đơn vị đích | Hệ số (`unit_scale`) | Đối chiếu fixture |
|---|---|---|---|---|
| `temperature` | "C to tenths" (độ C, đến phần mười) | °C | 1.0 | 2.9 đến 18.3, hợp lý cho Sa Pa tháng 1 |
| `dew_point_temperature` | "C to tenths" | °C | 1.0 | 0.6 đến 12.4 |
| `relative_humidity` | "whole percent" | % | 1.0 | 45 đến 98 |
| `sea_level_pressure` | hPa | hPa | 1.0 | cả 100 dòng trống, không đối chiếu được |
| `altimeter` | "millibars/hPa" | hPa | 1.0 | cả 100 dòng trống, không đối chiếu được |
| `wind_speed` | "meters per second" | m/s | 1.0 | 0.0 đến 5.0 |
| `wind_direction` | "whole degrees", từ hướng bắc thật, 360 = bắc | độ | 1.0 | 20 đến 999 (xem mục 5) |
| `visibility` | kilometers | km | 1.0 | 0.5 đến 20.0 |

Kết luận **[PDF]**: NOAA đã trả sẵn °C, %, hPa, m/s, km, nên mọi hệ số bằng 1.0; không cần đổi từ tenths hay knots. Khoảng giá trị của fixture khớp các đơn vị này. Cột `station_level_pressure` (không thuộc 8 biến, có trong fixture, 837.2 đến 852.5) khớp hPa ở độ cao 1581 m. Tài liệu **không có trong tài liệu** về khoảng giá trị hợp lệ của từng biến (khoảng này nằm ngoài ba PDF; các kiểm tra "gross limits" và "world records" chỉ được nhắc tên ở mã QC, DOC tr.12-13).

## 4. Mã chất lượng `_Quality_Code` (DOC tr.12-15, Bảng 3)

**Phạm vi.** **[PDF]** Bộ kiểm tra chung (mã chữ thường a-z) chỉ áp cho 6 biến: `temperature`, `dew_point_temperature`, `station_level_pressure`, `sea_level_pressure`, `wind_direction`, `wind_speed` (DOC tr.12). Với biến khác (trong 8 biến của ta là `relative_humidity`, `altimeter`, `visibility`) NOAA "giữ nguyên thông tin QC của nguồn gốc (legacy)" (DOC tr.12). Nghĩa của mã số phụ thuộc **nhóm nguồn**.

### 4.1 Mã chữ của bộ kiểm tra chung (DOC tr.12-13)

`a` repeated day streaks · `b` distribution - all · `c` climatological outlier · `d` distribution - monthly · `e` clean up · `f` frequent value · `h` high flag rate · `i` precision · `k` repeating streaks · `l` failed logistical consistency · `m` humidity · `n` neighbour comparison outlier · `o` odd cluster · `p` pressure · `r` world records exceedance · `s` spike check · `t` timestamp issue · `u` diurnal inconsistency check · `v` variance · `w` winds · `x` excess streak proportion · `z` wind logical - calm masked zero direction.

**[PDF]** DOC chỉ liệt kê tên từng kiểm tra, không viết rõ "mã chữ = kiểm tra bị trượt". **[Suy luận]** Đây là cờ gắn lên giá trị bị kiểm tra đánh dấu; coi mọi mã chữ là không đạt. Riêng `z` ("calm masked zero direction") liên quan tới hướng gió khi lặng gió, cần xem trong khảo sát dữ liệu thật (mục 7).

### 4.2 Mã số/chữ cũ (legacy) theo nhóm nguồn

**Nhóm A**, nguồn 313, 314, 315, 322, 335, 343, 344, 346 (DOC tr.13):

| Mã | Nghĩa |
|---|---|
| 0 | Passed gross limits check |
| 1 | Passed all quality control checks |
| 2 | Suspect |
| 3 | Erroneous |
| 4 | Passed gross limits check, data originate from an NCEI data source |
| 5 | Passed all quality control checks, data originate from an NCEI data source |
| 6 | Suspect, data originate from an NCEI data source |
| 7 | Erroneous, data originate from an NCEI data source |
| 9 | Passed gross limits check if element is present |
| A | Data value flagged as suspect, but accepted as good value |
| U | Data value replaced with edited value |
| P | Data value not originally flagged as suspect, but replaced by validator |
| I | Data value not originally in data, but inserted by validator |
| M | Manual change made to value based on information provided by NWS or FAA |
| R | Data value replaced with value computed by NCEI software |

**Nhóm B**, nguồn 220, 221, 222, 223, 347, 348 (DOC tr.13):

| Mã | Nghĩa |
|---|---|
| 0 | Not Checked |
| 1 | Good |
| 2 | Suspect |
| 3 | Erroneous |
| 4 | Calculated |
| 5 | Removed |

**Va chạm giữa hai nhóm [PDF]:** cùng ký tự nhưng nghĩa khác. `0` là "đạt kiểm tra giới hạn thô" ở nhóm A nhưng "chưa kiểm tra" ở nhóm B. `4` là "đạt giới hạn thô" ở nhóm A nhưng "tính ra (calculated)" ở nhóm B. `5` là "đạt mọi kiểm tra" ở nhóm A nhưng "đã loại bỏ (removed)" ở nhóm B. Một danh sách `qc_pass` duy nhất cho mọi nguồn sẽ chấp nhận hoặc loại nhầm một trong hai nhóm.

**Nhóm khác (ngoài 8 biến hoặc ngoài dữ liệu VN, ghi cho đủ):**

- Nguồn 220, 221, 222, 223, 313, 314, 315, 322, 335, 343, 344, 346, 347, 348, riêng `relative_humidity` và `wet_bulb_temperature` (là biến tính ra, không đo trực tiếp): cờ `o` = ngoài khoảng (độ ẩm < 1 hoặc > 100); `f` = một hoặc nhiều đầu vào đo bị nghi ngờ/lỗi (DOC tr.14).
- Nguồn 345 (chỉ độ ẩm và tốc độ gió): 0 = Good, 1 = Issue (tràn độ dài trường), 3 = Error (DOC tr.15).
- Nguồn 382 (chỉ lượng mưa, bảng mã riêng X, N, Y, K, G, O, Z, A, M, D, Q, q, R; "Blank = did not fail any quality assurance check"): DOC tr.14-15. Không thuộc 8 biến của dự án.

### 4.3 Ô `_Quality_Code` để trống

- **[PDF]** Chỉ nguồn 382 (lượng mưa) có câu "Blank = did not fail any quality assurance check" (DOC tr.14). Với 8 biến của ta: **không có trong tài liệu** ý nghĩa của ô trống.
- **[Fixture]** `relative_humidity_Quality_Code` trống ở cả 100 dòng (kèm `Measurement_Code` = `D`, derived, DOC tr.12); `wind_direction_Quality_Code` trống ở 50 dòng, đúng 50 dòng lặng gió; `temperature`, `dew_point_temperature`, `visibility` luôn là `1`; `wind_speed_Quality_Code` là `1` (50 dòng) hoặc `4` (50 dòng lặng gió).
- **[Suy luận]** Nếu `qc_empty_is_pass` = false thì mất toàn bộ `relative_humidity` và mọi hướng gió lúc lặng gió ở fixture. Đây là quyết định phải dựa trên khảo sát dữ liệu thật (mục 7), không chốt từ fixture.
- **[Fixture]** Mọi dòng lặng gió có `wind_speed_Quality_Code` = `4` (nhóm B: Calculated). Một `qc_pass` không chứa `4` sẽ bỏ hết tốc độ gió lúc lặng gió (giá trị 0.0 là quan trắc hợp lệ).

## 5. Giá trị đặc biệt

| Mục | Điều tài liệu nói | Điều quan sát |
|---|---|---|
| Hướng gió khi lặng gió | **[PDF]** "A direction of '000' is given for calm winds" (DOC tr.7). Mã `z` = "Wind logical - calm masked zero direction" (DOC tr.13). | **[Fixture]** 50/100 dòng có `wind_direction` = `999`, và đúng các dòng này có `wind_direction_Measurement_Code` = `C` (Calm; DOC tr.9 Bảng 2 "C-Calm"), `wind_speed` = `0.0`, `wind_direction_Quality_Code` trống. Không dòng nào có `000`. |
| 999 của hướng gió | **không có trong tài liệu** (ba PDF không nhắc `999` cho `wind_direction`) | **[Fixture]** như trên. |

**Kết luận:** `special_values.wind_direction.calm = 999` là **quan sát từ dữ liệu, mâu thuẫn với tài liệu (tài liệu nói `000`)**, không phải quy tắc NOAA. Trùng với quy ước của dự án (CLAUDE.md mục 4: 999 → sin/cos = 0, 0). Khảo sát VM 2023 đã xác nhận (mục 7): 38010 dòng 999, không dòng nào bằng `0`; 999 đi cùng Measurement `C` (22074) và `V` (15935).

Các giá trị đặc biệt khác: tài liệu nhắc `-9999` là "special missing value" của lượng mưa nguồn 382 (DOC tr.14) và `-999.9` là độ cao thiếu trong danh sách trạm (DOC tr.5); cả hai không áp cho 8 biến của ta. Với 8 biến: **không có trong tài liệu** mã thiếu nào khác; khảo sát (mục 7) không thấy sentinel lạ (9999, -9999) trong min/max của 8 biến.

## 6. Loại bản tin, nguồn, mã đo

**`_Report_Type` (DOC tr.15-16, Bảng 4).** Mã trong bảng: AERO, AUST, AUTO, BOGUS, BRAZ, COOPD, COOPS, CRB, FM12 (SYNOP fixed land station), FM13 (SHIP), FM14 (SYNOP mobile land station), FM15 (METAR aviation routine weather), FM16 (SPECI aviation selected special weather), FM18 (BUOY), FM94_1 (high-resolution WMO BUFR surface land observations), GREEN, MESOH, MESOS, MESOW, MEXIC, NSRDB, PCP15, PCP60, SSA (ghi trong bảng là "SAA-Synoptic-airways-auto-merged"), SAAU, SAO, SAOSP, SHEF, SMARS, SOD, SOM, SURF, SYAE (Synop and aero merged), SYAU (Synop and auto merged), SYMT (Synop and METAR merged), SYSA (Synop and airways merged), WBO, WNO. Mã riêng cho nguồn 382: `4` (DSI-3240), `H` (HPD-C high res), `6` (DSI-3260). **[Fixture]** Dữ liệu fixture chỉ có `FM12` (cho mọi cột `_Report_Type` có giá trị).

**Chênh lệch giữa các loại bản tin [PDF]:** FM-15 là bản tin routine "transmitted at a standard time (near the end of the hour: at or after minute 45)"; FM-16 (SPECI) được phát "at other (non-standard) times, when conditions change" (DOC tr.16-17). Tài liệu không xếp hạng loại bản tin nào "tốt" hơn.

**`_Source_Code` (Bảng 6, SRC tr.1-15).** **[PDF]** DOC tr.18 chỉ trỏ sang SRC. SRC là bảng gồm mã nguồn, chính sách dữ liệu, tên bộ dữ liệu, tên nguồn, phạm vi địa lý, năm đầu/cuối. Các mã liên quan tới dự án:

| Mã | Bộ dữ liệu / nguồn (rút gọn từ SRC) | Phạm vi | Năm đầu-cuối | Nhóm QC (mục 4.2) | Trang SRC |
|---|---|---|---|---|---|
| **220** | USAF/14th Weather Squadron Surface Weather Observation database: "Stations indexed to World Meteorological Organization (WMO) Identifier"; chính sách "WMO Resolution 40" | Global | để trống | B | tr.2 |
| 221 | Cùng cơ sở dữ liệu USAF/14th: "Stations indexed to former WMO Identifiers (termed "AFWA" id's)" | Global | để trống | B | tr.2 |
| 222 | Cùng cơ sở dữ liệu USAF/14th: "NOAA Coastal-Marine Automated Network (C-MAN) stations" | North America | để trống | B | tr.2 |
| 223 | Cùng cơ sở dữ liệu USAF/14th: "Stations indexed to an International Civil Aviation Organization (ICAO) Identifier" | Global | để trống | B | tr.2 |
| 313, 314, 315 | NOAA CDMP sub_daily_US (Climate Database Modernization Program, DSI 3850, 3851, 3853) | USA | 1892-1948, 1928-1948, 1948-1997 | A | tr.12 |
| 322 | Mexico_ISD, "NCEI datasets" | Mexico | không đọc được rõ | A | tr.13 |
| 335 | NCEI DSI-3280 (NOAA/NCEI) | không ghi | không ghi | A | tr.14 |
| 343, 344 | NCEI/ASOS/AWOS; NCEI/MAPSO | USA | 2004-nay | A | tr.14 |
| 345 | NCEI/US CRN | USA | 2001-nay | riêng (mã 0, 1, 3) | tr.15 |
| 346 | NCEI/SURFRAD | USA | 2004-nay | A | tr.15 |
| 347, 348 | NCEI/FAA; NCEI/CANA | USA | đang tiếp tục | B | tr.15 |
| 382 | Coop HPD (U.S. Coop Hourly Precipitation) | USA | đang tiếp tục | riêng (mưa) | tr.15 |
| **412** | "SYNOP/FM12 or BUFR Surface Land Observations decoded by NOAA/NCEI" | Global | 2026-nay | **không có trong tài liệu** (412 không xuất hiện trong DOC Bảng 2, 3) | tr.15 |
| **413** | "METAR/FM15/FM16 decoded by NOAA/NCEI" | Global | 2026-nay | **không có trong tài liệu** | tr.15 |

(Các mã nguồn khác trong SRC, phần lớn là dữ liệu lịch sử thế kỷ 19-20 của châu Âu, châu Phi, ISPD..., không liên quan tới VN 2010-2025 nên không liệt kê.)

- **[Fixture]** Chỉ thấy nguồn `220`, với `Source_Station_ID` = `WMO-48802`, khớp mô tả của 220 ("stations indexed to WMO Identifier"): xác nhận chéo giữa SRC và dữ liệu.
- **[Suy luận từ SRC]** (a) Bốn mã 220-223 cùng một cơ sở dữ liệu (USAF/14th), chỉ khác cách đánh chỉ số trạm (WMO, WMO cũ, C-MAN, ICAO), nên cùng một quan trắc có thể xuất hiện dưới hai mã (ví dụ một sân bay có cả WMO ID và ICAO). (b) Các mã nhóm A có ghi phạm vi đều là Mỹ hoặc Mexico (335 không ghi phạm vi), 347-348 và 382 là Mỹ; chỉ 220, 221, 223 (Global) và 412, 413 (Global, từ 2026) có phạm vi toàn cầu. Do đó với VN 2010-2025, nhiều khả năng chỉ gặp 220-223; 412, 413 theo cột năm đầu chỉ có từ 2026. Đây là suy luận từ phạm vi địa lý, không phải khẳng định của NOAA. Đã kiểm tra bằng khảo sát: VM 2023 chỉ có nguồn 220 và 223 (mục 7); qua 16 năm 2010-2025 có thêm 221 và một mã 999 không có trong SRC, không có nhóm A (mục 10).
- **[Suy luận]** Hệ quả cho QC: vì khảo sát 16 năm (mục 10) không thấy nguồn nhóm A, chỉ cần nghĩa mã của nhóm B, và va chạm 0/4/5 giữa nhóm A và B (mục 4.2) không xảy ra trong thực tế. Nguồn `999` (2025) chưa rõ nhóm QC.

**`_Measurement_Code` (DOC tr.9-12, Bảng 2).** Gió (`wind_speed`, `wind_direction`): A-Abr-Beauf, B-Beaufort, C-Calm, H-5min-avg-spd, N-Normal, R-60min-avg-spd, Q-Squall, T-180min-avg-spd, V-Variable. Tầm nhìn: với nguồn 220, 221, 222, 223, 347, 348: A (aircraft horiz vis), L (aircraft slant rng vis), M (max), N (min), P (prevailing), S (sector); với nguồn 313, 314, 315, 322, 335, 343, 344, 346: N (not variable), V (variable). Độ ẩm tương đối: `D` = derived, tính từ nhiệt độ khô và điểm sương (các nguồn 220-223, 313-315, 322, 335, 343, 344, 346-348; DOC tr.12). Không có bảng mã đo cho `temperature`, `dew_point_temperature`, `sea_level_pressure`, `altimeter` trong tài liệu: **không có trong tài liệu**. **[Fixture]** `wind_*`: `C` hoặc `N` (50/50); `visibility`: `P` (100 dòng); `relative_humidity`: `D` (100 dòng); `temperature`, `dew_point_temperature`: trống.

## 7. Kết quả khảo sát VM 2023

Nguồn số liệu: `results/pipeline/code_survey/20261030T075011Z_f28e7c3.json` (job `src/bdwf/spark/jobs/survey_codes.py`, `config.format` = `parquet`, `hdfs:///raw/ghcnh/parquet/year=2023`, `single-node`, `metrics.seconds` = 8.57; chạy một lần). `metrics.n_rows` = 187715, khớp `results/pipeline/read_check/*.json`. Đếm trên dòng thô, chưa khử trùng (cặp file `VMUg` trùng của Phase 2 được đếm hai lần). `git_dirty` = `true` trong file này vì lúc chạy các file job còn untracked (nguyên nhân thật, không phải lỗi).

Lệnh đã chạy (PowerShell, node-1):

```powershell
docker exec bdwf-tools bash /workspace/infra/scripts/package_py.sh
docker exec bdwf-tools spark-submit --master spark://localhost:7077 --py-files /workspace/dist/bdwf.zip /workspace/src/bdwf/spark/jobs/survey_codes.py --raw-root hdfs:///raw/ghcnh --year 2023 --format parquet 2>&1 | Tee-Object logs/p3_survey.log
```

**Mã thực sự có ở VM 2023** (mọi nhóm có giá trị, cả 8 biến):

| Trường | Giá trị gặp | Ghi chú |
|---|---|---|
| `_Report_Type` | `FM12`, `FM15` | không có `SYMT`, `FM16`, ... |
| `_Source_Code` | `220`, `223` | đều nhóm B; không gặp 221, 222, 412, 413, hay nhóm A |
| `_Quality_Code` | trống, `0`, `1`, `2`, `4`, `5`, `f` | không có mã chữ nào khác ngoài `f` |

Tổ hợp (`temperature`, dòng có giá trị): `FM15`+`223` 114100; `FM12`+`220` 59230; `FM12`+`223` 14372. Không có `FM15`+`220`.

**Số dòng có giá trị, và bao nhiêu bị loại theo quy tắc đã chốt (`["1","4"]` + QC trống):**

| Biến | n_value | Nhận | Bị loại (theo mã QC) |
|---|---|---|---|
| `temperature` | 187702 | 187665 | 37 (QC `2`) |
| `dew_point_temperature` | 187467 | 187447 | 20 (QC `2`) |
| `relative_humidity` | 187460 | 187417 | 43 (QC `f`) |
| `sea_level_pressure` | 72183 | 72176 | 7 (QC `2`) |
| `altimeter` | 119713 | 119675 | 38 (QC `2`) |
| `wind_speed` | 187668 | 187666 | 2 (QC `2`) |
| `wind_direction` | 187674 | 181015 | 6652 (QC `5`) + 7 (QC `0`) |
| `visibility` | 187675 | 187675 | 0 |

`n_not_castable` = 0 ở mọi nhóm của cả 8 biến (không có chuỗi lạ như `T`).

**Ý nghĩa của QC trống và QC `4` (đã kiểm tra trên JSON):**
- Mọi dòng **có giá trị** mà QC trống đều là `relative_humidity` (187417 dòng, Measurement `D` derived) hoặc `wind_direction` = 999 (31351 dòng: 18694 `FM15`/223 + 9555 `FM12`/220 + 3102 `FM12`/223). Ở `temperature`, `dew_point_temperature`, `sea_level_pressure`, `altimeter`, `wind_speed`, `visibility` không có dòng nào có giá trị mà QC trống. Đây là căn cứ cho `qc_empty_is_pass: true`.
- QC `4` (nhóm B "Calculated") là: `wind_speed` = 0 lúc lặng gió (9456 `FM12`/220 + 3068 `FM12`/223 + 1 `FM15`/223, min = max = 0.0); `visibility` `FM15`/223 trong khoảng 8.0 đến 11.265 km (12225 dòng); và 282 dòng `temperature` (87), `dew_point_temperature` (87), `altimeter` (93), `sea_level_pressure` (15). Loại `4` sẽ bỏ hết tốc độ gió lúc lặng gió, nên `4` nằm trong `qc_pass`.
- QC `2` (nghi ngờ), `f` (độ ẩm: đầu vào nghi ngờ), `5`, `0` bị loại.

**Hệ quả cần nhớ (hướng gió):** 6652 dòng `wind_direction` = 999 mang QC `5` ("Removed" ở nhóm B: 6030 nguồn 220 + 622 nguồn 223) và 7 dòng QC `0` ("Not Checked": 4 nguồn 223 + 3 nguồn 220) bị loại, tức thành **thiếu (mask 0)**, không thành lặng gió (0,0). Chỉ 31351 trên 38010 dòng 999 (82.5%) được giữ làm lặng gió.

**Hướng gió 999 (đối chiếu `metrics.wind_direction_by_measurement_code`):** tổng 38010 dòng 999 gồm Measurement `C` (calm) 22074 dòng (100% số dòng `C` là 999), `V` (variable) 15935 trên 39888 dòng `V`, và 1 dòng `N`. Không có dòng nào bằng `000` (`n_zero` = 0 ở mọi nhóm). Khác tài liệu NOAA (DOC tr.7: lặng gió là `000`).

**Khoảng giá trị (kiểm tra đơn vị, `min_value`/`max_value` trong JSON):** khớp °C, %, hPa, m/s, km, không có sentinel lạ (9999, -9999) trong 8 biến: `temperature` 2.6 đến 41.0 (QC 1); `dew_point_temperature` -9.1 đến 31.5; `relative_humidity` 15 đến 100; `altimeter` 995.0 đến 1033.0; `wind_speed` 0 đến 25.0 m/s (QC 1); `visibility` 0 đến 70.0 km (QC 1); `wind_direction` 10 đến 360 độ khi không phải 999.

**Hai phát hiện thêm:**
1. **Kiểu Parquet thật** (`metrics.dtypes`): `wind_direction`, `relative_humidity`, `visibility` là `string`; `temperature`, `dew_point_temperature`, `sea_level_pressure`, `altimeter`, `wind_speed` là `double`. Bước `clean` (Task 2) phải ép về một kiểu thống nhất (string rồi double) trước khi unpivot (`stack()` đòi mọi cột cùng kiểu); PSV thì mọi cột là `string`.
2. **`sea_level_pressure` min = 860.0 hPa** (`FM12`, nguồn 220, QC `1`): giá trị không hợp lý về vật lý nhưng qua QC. Nguồn: `results/pipeline/code_survey/20261030T075011Z_f28e7c3.json`, `metrics.variables.sea_level_pressure.groups`: nhóm `FM12`/220/QC `1` có min 860.0 và max 1035.2 (chính nhóm này); các nhóm còn lại: `FM12`/223/QC `1` 995.9 đến 1031.9, `FM12`/220/QC `4` 997.3 đến 1023.2, `FM12`/223/QC `4` 1004.6 đến 1005.4, `FM12`/220/QC `2` 993.8 đến 1022.2 (QC `2` không nằm trong `qc_pass`, bị loại). Gộp mọi nhóm khác ngoài nhóm có 860.0: 993.8 đến 1031.9. Chỉ ghi là phát hiện; **không thêm quy tắc chặn khoảng giá trị** (ngoài phạm vi plan); để dành cho thống kê mô tả (Task 7).

## 8. Quyết định đã chốt (người dùng, 2026-10-30; ghi vào `config/ghcnh_rules.yaml`)

| Khóa | Giá trị | Lý do và mức chắc chắn |
|---|---|---|
| `report_type_priority` | `["FM12", "FM15"]` | Chỉ hai loại có thật ở VM 2023. FM12 trước vì dữ liệu FM12 có phần thập phân 0.1 (ví dụ `temperature` 2.6, 41.0; `visibility` 0.049) trong khi FM15 quan sát được 7.0 đến 40.0 (`temperature`, QC `1`; khảo sát chỉ có min/max theo nhóm nên không chứng minh được FM15 là số nguyên: đó là **[Suy luận]**). Phần thập phân của FM12 là **[Khảo sát]**; tài liệu NOAA không xếp hạng loại bản tin (DOC tr.15-17) |
| `source_code_priority` | `["220", "223"]` | Chỉ hai nguồn có thật ở VM 2023, đều nhóm B (SRC tr.2). `220` (chỉ số WMO) trước `223` (chỉ số ICAO): thứ tự để kết quả xác định, **[Suy luận]** |
| `qc_pass` | `default: ["1","4"]`, không ngoại lệ theo biến | Một danh sách chung theo nghĩa nhóm B (mục 4.2). Khảo sát VM 2023 chỉ có nguồn nhóm B (220, 223); 16 năm không có nguồn nhóm A nên không va chạm mã A/B (mục 6, 10). Loại `0`, `2`, `3`, `5`, mọi mã chữ |
| `qc_empty_is_pass` | `true` | Mọi dòng có giá trị mà QC trống đều là độ ẩm (derived) hoặc `wind_direction` = 999 (mục 7) |
| `special_values.wind_direction.calm` | `999` | 999 → sin/cos = (0, 0), mask = 1. Quan sát từ dữ liệu, **khác tài liệu NOAA (000)**; gồm cả Measurement `C` (calm) và `V` (variable), mục 7 |
| `unit_scale` | mọi biến 1.0 | NOAA đã trả °C, %, hPa, m/s, km (mục 3); min/max trong JSON khớp |
| `units` | °C, °C, %, hPa, hPa, m/s, độ, km | theo Bảng 1 (DOC tr.6-7) |

## 9. Còn mở / chuyển cho task sau

- **Task 2 (`clean`):** ép kiểu thống nhất trước khi unpivot (phát hiện 1 ở mục 7). Ghi số dòng bị loại vì nguồn ngoài {220, 223} nếu muốn lộ ngay khi dữ liệu năm khác có thêm nguồn; nếu một năm khác có nguồn nhóm A hoặc 221, 222, 412, 413, thêm vào `source_code_priority` và xem lại va chạm QC (mục 4.2, 6).
- **Task 7 (thống kê mô tả):** xem `sea_level_pressure` = 860.0 hPa; thống kê tỉ lệ `wind_direction` 999 bị mất vì QC `5` (6652 dòng).
- Quy tắc ở mục 8 được chốt trên VM 2023. Khảo sát 16 năm đã chạy (mục 10): có mã ngoài danh sách ưu tiên (`SYMT`, `FM16`, `AUTO`, `221`, `999`); chi tiết và lựa chọn ở mục 10.4.

## 10. Khảo sát 16 năm (2010–2025)

Nguồn số liệu: 16 file `results/pipeline/code_survey/*.json`, mỗi năm một file (`config.year` = năm, `config.format` = `parquet`, `single-node`; năm 2023 là `20261030T075011Z_f28e7c3.json`, chính là file ở mục 7). Tổng `metrics.n_rows` = 2618185 (từ 114405 năm 2010 đến 188660 năm 2024). Cả 16 file có `git_dirty` = `true`. Số trong mục này lấy bằng đoạn Python sau (chạy ở gốc repo; `PYTHONIOENCODING=utf-8` vì console Windows là cp1252; đừng thêm `-I`, chế độ này bỏ qua biến môi trường đó):

```python
import glob, json
from collections import defaultdict

D = {}
for f in sorted(glob.glob("results/pipeline/code_survey/*.json")):
    d = json.load(open(f, encoding="utf-8"))
    D[d["config"]["year"]] = d["metrics"]
groups = [(y, v, g) for y, m in D.items() for v, x in m["variables"].items()
          for g in x["groups"] if g["n_value"]]
print("năm:", sorted(D), "| dtypes giống 2023:", all(m["dtypes"] == D[2023]["dtypes"] for m in D.values()),
      "| n_not_castable:", sum(x["totals"]["n_not_castable"] for m in D.values() for x in m["variables"].values()))
print("QC:", sorted({g["quality_code"] or "(trống)" for _, _, g in groups}),
      "| nguồn:", sorted({g["source_code"] for _, _, g in groups}))
# (c) giá trị QC đạt (1, 4, trống) ngoài danh sách ưu tiên, cộng qua 8 biến, theo năm
c = defaultdict(lambda: defaultdict(int))
for y, v, g in groups:
    if g["quality_code"] in ("1", "4", None) and (g["report_type"] not in ("FM12", "FM15") or g["source_code"] not in ("220", "223")):
        c[(g["report_type"], g["source_code"])][y] += g["n_value"]
for k, ys in sorted(c.items(), key=lambda kv: -sum(kv[1].values())):
    print("(c)", k, sum(ys.values()), dict(sorted(ys.items())))
# (d) QC trống có giá trị ở biến khác relative_humidity, wind_direction
d = defaultdict(lambda: [0, set(), 1e9, -1e9])
for y, v, g in groups:
    if g["quality_code"] is None and v not in ("relative_humidity", "wind_direction"):
        e = d[(v, g["report_type"], g["source_code"])]
        e[0] += g["n_value"]; e[1].add(y); e[2] = min(e[2], g["min_value"]); e[3] = max(e[3], g["max_value"])
for k, (n, ys, lo, hi) in sorted(d.items()):
    print("(d)", k, n, sorted(ys), lo, hi)
```

Chạy: lưu đoạn trên thành `khao_sat_16_nam.py` rồi `PYTHONIOENCODING=utf-8 python khao_sat_16_nam.py`. Kết quả chạy ngày 2026-10-31 khớp mọi số bên dưới.

### 10.1 Điều không đổi so với 2023

- **(a) Kiểu dữ liệu:** `metrics.dtypes` của 8 cột giá trị giống hệt 2023 ở cả 16 năm (`wind_direction`, `relative_humidity`, `visibility` là `string`; năm biến còn lại `double`). `n_not_castable` = 0 ở mọi nhóm, mọi biến, mọi năm.
- **(e) Mã QC và nguồn:** QC chỉ có trống, `0`, `1`, `2`, `4`, `5`, `f` (cùng tập với 2023). Nguồn: `220`, `221`, `223` và `999`; **không có nguồn nhóm A** (313, 314, 315, 322, 335, 343, 344, 346), nên va chạm mã QC A/B (mục 4.2) không xảy ra. Report type: `AUTO`, `FM12`, `FM15`, `FM16`, `SYMT`.
- **Hướng gió:** tổng dòng 999 qua 16 năm theo QC: trống 431316, `0` 47934, `5` 22120, `2` 1 (QC `0`, `5` bị loại, tức thành thiếu). Có 44 dòng `000`, chỉ ở 2025 (nguồn `999`, QC trống); do đó câu "không có dòng `000`" ở mục 5, 7 chỉ đúng cho 2023.
- Số giá trị bị loại vì QC (cộng 16 năm): `wind_direction` QC `0` 47934, QC `5` 22120, QC `2` 5; `relative_humidity` QC `f` 483; QC `2` ở `temperature` 352, `altimeter` 258, `dew_point_temperature` 214, `sea_level_pressure` 198, `wind_speed` 144.

### 10.2 Điều mới so với 2023

**(b) Bộ ba (QC, report_type, source_code) có giá trị mà 2023 không có**, theo năm (các năm 2015-2018 và 2020-2024: không có bộ ba mới):

| Năm | Số bộ ba mới | Tóm tắt |
|---|---|---|
| 2010 | 8 | `SYMT`/223 (QC `1`, trống, `4`, `2`), `FM16`/223, `AUTO`/223 |
| 2011 | 8 | `SYMT`/223, `FM16`/223, `FM12`/**221** |
| 2012 | 11 | như 2011 cộng `AUTO`/223 và `SYMT`/223 QC `f` |
| 2013 | 3 | `SYMT`/223 (QC `1`, trống), `FM12`/223 QC `0` (1833 giá trị) |
| 2014 | 1 | `FM12`/223 QC `0` (2617 giá trị) |
| 2019 | 1 | `FM12`/223 QC `0` (1 giá trị) |
| 2025 | 5 | `FM15`/**999** và `FM16`/**999** (QC trống), `FM15`/220 (QC `1`, trống, `4`: 21 giá trị) |

Các nhóm `FM12`/223 QC `0` bị loại bởi `qc_pass`.

**(c) Giá trị có QC đạt (`1`, `4`, trống) nằm NGOÀI danh sách ưu tiên** (khác `FM12`/`FM15` hoặc khác `220`/`223`; cộng `n_value` qua 8 biến):

| (report_type, source) | Tổng | Theo năm |
|---|---|---|
| (`SYMT`, `223`) | 271166 | 2010: 82575; 2011: 90309; 2012: 83160; 2013: 15122 |
| (`FM15`, `999`) | 4846 | chỉ 2025 |
| (`FM16`, `999`) | 4827 | chỉ 2025 |
| (`FM16`, `223`) | 39 | 2010: 8; 2011: 12; 2012: 19 |
| (`AUTO`, `223`) | 21 | 2010: 7; 2012: 14 |
| (`FM12`, `221`) | 14 | 2011: 7; 2012: 7 |

Tổng 280913 trên 18319571 giá trị QC đạt (1.5%). Mọi ô khớp số điều phối đã nêu (`SYMT`/223 là 271166 khi chỉ tính QC đạt; nếu tính mọi mã QC thì 271171, chênh 5 giá trị QC `2`/`f`). `FM15`/220 (2025, 21 giá trị) nằm trong cả hai danh sách ưu tiên nên không thuộc bảng này.

**(d) QC trống mà có giá trị ở biến KHÁC `relative_humidity`, `wind_direction`:**

| Biến | Nhóm | Số giá trị | Năm | Khoảng |
|---|---|---|---|---|
| `visibility` | `FM15`/223 | 49 | 2013-2018 | 1.5 đến 11.265 km |
| `temperature` | `FM15`/999; `FM16`/999 | 826; 819 | 2025 | 24 đến 34 °C (`FM16`: 24 đến 33) |
| `dew_point_temperature` | `FM15`/999; `FM16`/999 | 826; 819 | 2025 | 22 đến 28 °C |
| `altimeter` | `FM15`/999; `FM16`/999 | 826; 818 | 2025 | 1001 đến 1010 hPa |
| `wind_speed` | `FM15`/999; `FM16`/999 | 826; 819 | 2025 | 0 đến 11.8 m/s |

Mỗi biến của nguồn `999` có khoảng 1645 giá trị (1644 ở `altimeter`). Cùng nguồn `999` còn có `relative_humidity` (826 + 819) và `wind_direction` (716 + 733, trong đó 44 dòng bằng `000`), đã tính trong (c); `sea_level_pressure` và `visibility` không có. Nguồn **`999` không có trong `ghcnh-source-list.pdf`**: đã tìm lại `999` như một từ riêng trong văn bản trích SRC (tr.1-15) bằng `grep -w`, 0 kết quả (chuỗi "999" chỉ xuất hiện trong năm 1999); cũng không có trong DOC Bảng 2, 3. Vậy **không có trong tài liệu đã đọc**. Không có căn cứ để nói 999 là gì (theo SRC, 412 và 413 là nguồn từ 2026, nhưng không có bằng chứng liên hệ). Nguồn này chỉ có ở 2025.

### 10.3 Hệ quả của quy tắc hiện hành (đã đối chiếu `src/bdwf/spark/clean.py`)

- **Mã ngoài danh sách ưu tiên không bị loại.** `clean.py` bước 3 chỉ lọc theo giá trị số và `qc_pass`; bước 4 chỉ xếp hạng bằng `_rank`, trong đó giá trị ngoài `report_type_priority` / `source_code_priority` nhận hạng `len(order) + 1`, tức xếp cuối khi trùng (station, mốc, biến) và vẫn được giữ nếu là bản duy nhất. Vì vậy `SYMT`/223 (271166 giá trị, 2010-2013), `FM16`, `AUTO`, `FM12`/221 và nguồn `999` đều vào bảng curated; chúng chỉ thua `FM12`/`FM15` và `220`/`223` khi cùng một mốc.
- **Nguồn `999` được nhận vì `qc_empty_is_pass` = `true`** (quyết định của người dùng): chúng có QC trống. Nếu `qc_empty_is_pass` = `false` thì cả `999` lẫn toàn bộ `relative_humidity` và hướng gió 999 bị loại. Giá trị 2025 của `999` (temperature 24-34 °C, dew point 22-28 °C, altimeter 1001-1010 hPa) có vẻ hợp lý về vật lý, nhưng chưa biết nguồn là gì.
- **Quy tắc ở mục 8 được chốt trên 2023.** Lý do FM12 trước FM15 (độ phân giải) và `220` trước `223` rút từ 2023; các năm 2010-2013 có `SYMT`/223 chiếm tỉ trọng lớn nhưng xếp cuối.

### 10.4 Việc cần người dùng quyết

Hiện chưa đổi YAML, chưa đổi code.

| Lựa chọn | Nội dung | Chi phí |
|---|---|---|
| **K1 (giữ nguyên)** | Giữ `report_type_priority` / `source_code_priority` như hiện tại; mã ngoài danh sách xếp cuối nhưng vẫn được nhận | Không. Phần bị ảnh hưởng 280913 / 18319571 giá trị (1.5%), tập trung ở 2010-2013 (`SYMT`) và 2025 (`999`) |
| K2 | Thêm allow-list nguồn (ví dụ chỉ `220`, `221`, `223`) và/hoặc report type; loại `999` (tùy chọn cả `SYMT`) | Đổi YAML + `clean.py`, chạy lại `clean` + `build` (~15 phút) |
| K3 | Thêm `SYMT`, `221`, `FM16` vào danh sách ưu tiên theo ý nghĩa (ví dụ `SYMT` ngay sau `FM12`) | Đổi YAML, chạy lại `clean` + `build`; thứ tự là **[Suy luận]** |

Khuyến nghị: K1 cho `SYMT`/223, `FM16`, `AUTO`, 221 (tỉ lệ nhỏ, cùng nguồn 223/221 đã rõ nghĩa). Với nguồn `999` (9673 giá trị, chỉ 2025, không rõ nghĩa), cân nhắc K2 để loại; nếu giữ thì chấp nhận rủi ro đó.
