# Kiến trúc hệ thống: Dự báo thời tiết trên dữ liệu lớn

Tài liệu này mô tả **hệ thống được xây như thế nào**: các thành phần, cách triển khai trên 3 máy, luồng dữ liệu, mô hình và các luồng dự báo. Nguồn:

- Yêu cầu và tiêu chí đạt: [`PRD.md`](PRD.md) (mã G*, X*, FR-*, NFR-*, E*).
- Lý do của từng lựa chọn: [`superpowers/specs/2026-10-25-weather-forecasting-bigdata-design.md`](superpowers/specs/2026-10-25-weather-forecasting-bigdata-design.md).
- Tài liệu kỹ thuật: [`references.md`](references.md) (mã H*, S*, DK*, T*, PT*…).

**Quy ước màu trong sơ đồ:**

| Màu | Ý nghĩa |
|---|---|
| Xanh dương | Lưu trữ (HDFS, file) |
| Cam | Xử lý (Spark, MapReduce) |
| Tím | Machine Learning (PyTorch, GPU) |
| Xanh lá | Nguồn dữ liệu bên ngoài |
| Xám, viền nét đứt | Phần mở rộng X1–X3 (làm sau phần lõi) |

---

## 1. Tổng quan

```mermaid
flowchart LR
    subgraph SRC["Nguồn dữ liệu"]
        NOAA["NOAA GHCNh<br/>PSV + Parquet<br/>~116 GB/năm"]
        WB["Weather benchmark<br/>21 biến, 10 phút"]
    end

    subgraph CLUSTER["Cụm Big Data · 3 laptop"]
        HDFS[("HDFS<br/>lưu trữ phân tán")]
        SPARK["Spark<br/>làm sạch · tạo tập · dự báo"]
        MR["MapReduce<br/>thống kê cơ bản"]
    end

    subgraph GPU["Huấn luyện · ngoài cụm"]
        TRAIN["PyTorch<br/>Kaggle / RTX 3070"]
    end

    subgraph OUT["Đầu ra"]
        PRED["Dự báo"]
        RES["Kết quả thí nghiệm<br/>+ biểu đồ"]
        DASH["Dashboard<br/>thời gian thực"]
    end

    NOAA -->|"ingest"| HDFS
    HDFS <--> SPARK
    HDFS -.-> MR
    SPARK -->|"tập Việt Nam"| TRAIN
    WB -->|"tái hiện paper"| TRAIN
    TRAIN -->|"checkpoint"| SPARK
    SPARK --> PRED
    SPARK --> RES
    TRAIN --> RES
    SPARK -.->|"X1 streaming"| DASH

    classDef src fill:#e8f5e9,stroke:#2e7d32,color:#1b5e20
    classDef store fill:#e3f2fd,stroke:#1565c0,color:#0d47a1
    classDef proc fill:#fff3e0,stroke:#ef6c00,color:#e65100
    classDef ml fill:#f3e5f5,stroke:#7b1fa2,color:#4a148c
    classDef ext fill:#f5f5f5,stroke:#9e9e9e,color:#616161,stroke-dasharray:5 5
    classDef out fill:#fafafa,stroke:#424242,color:#212121
    class NOAA,WB src
    class HDFS store
    class SPARK proc
    class TRAIN ml
    class MR,DASH ext
    class PRED,RES out
```

**Phân vai giữa các công nghệ** (đây là điều báo cáo phải nói rõ, xem PRD §1.3 và §9):

| Thành phần | Giải quyết bài toán | Không làm |
|---|---|---|
| **HDFS** | Lưu dữ liệu thô và đã xử lý trên nhiều máy, chịu lỗi bằng nhân bản | Không tính toán |
| **Spark** | Làm sạch, chuẩn hóa, đưa về lưới thời gian, tạo tập dữ liệu, dự báo phân tán, streaming | Không huấn luyện deep learning |
| **MapReduce** (X2) | Job thống kê/lọc cơ bản để so sánh với Spark | Không nằm trong pipeline chính |
| **PyTorch trên GPU** | Huấn luyện iTransformer, DLinear, Proposed | Không xử lý dữ liệu thô |

---

## 2. Triển khai vật lý

3 laptop Windows 11 ở **3 mạng wifi khác nhau**, nối với nhau qua mạng riêng ảo Tailscale. Mỗi máy chạy dịch vụ trong Docker (backend WSL2), container dùng mạng của máy (`network_mode: host`).

```mermaid
flowchart TB
    subgraph TS["Mạng riêng ảo Tailscale · WireGuard, xuyên NAT · IP 100.x.y.z"]
        direction LR

        subgraph N1["node-1 · master · i7-12650H · 16 GB · RTX 3070"]
            direction TB
            NN["NameNode"]
            SM["Spark Master"]
            DRV["Spark Driver<br/>+ Pandas baseline"]
            DN1[("DataNode")]
            W1["Spark Worker"]
            KF["Kafka (X1)"]
        end

        subgraph N2["node-2 · Ryzen 5 7535HS · 16 GB"]
            direction TB
            DN2[("DataNode")]
            W2["Spark Worker"]
        end

        subgraph N3["node-3 · i7-13650HX · 24 GB"]
            direction TB
            DN3[("DataNode")]
            W3["Spark Worker"]
        end
    end

    KAG["Kaggle GPU"]

    NN <-.->|"heartbeat · block report"| DN2
    NN <-.-> DN3
    SM <-.->|"đăng ký worker"| W2
    SM <-.-> W3
    DRV <-->|"task · kết quả"| W2
    DRV <--> W3
    DRV <-->|"export tập dữ liệu<br/>nhận checkpoint"| KAG

    classDef store fill:#e3f2fd,stroke:#1565c0,color:#0d47a1
    classDef proc fill:#fff3e0,stroke:#ef6c00,color:#e65100
    classDef ml fill:#f3e5f5,stroke:#7b1fa2,color:#4a148c
    classDef ext fill:#f5f5f5,stroke:#9e9e9e,color:#616161,stroke-dasharray:5 5
    class NN,DN1,DN2,DN3 store
    class SM,DRV,W1,W2,W3 proc
    class KAG ml
    class KF ext
```

Mỗi node có cùng một chồng phần mềm:

```mermaid
flowchart LR
    WIN["Windows 11<br/>+ Tailscale<br/>+ Windows Firewall"] --> WSL["WSL2<br/>mirrored networking<br/>.wslconfig giới hạn RAM/CPU"]
    WSL --> DOCKER["Docker Engine<br/>Compose"]
    DOCKER --> SVC["Container<br/>Hadoop · Spark · Kafka<br/>network_mode: host"]

    classDef proc fill:#fff3e0,stroke:#ef6c00,color:#e65100
    class WIN,WSL,DOCKER,SVC proc
```

### 2.1. Vai trò và tài nguyên

| Node | Máy | Dịch vụ | Ổ cho HDFS | Ghi chú |
|---|---|---|---|---|
| node-1 | i7-12650H (16 luồng), 16 GB RAM, RTX 3070 8 GB | NameNode, Spark Master, Spark Driver, DataNode, Worker, Kafka (X1), ResourceManager (nếu dùng YARN cho X2) | ~120 GB | Máy làm việc chính; chạy Pandas baseline (E2) và huấn luyện local |
| node-2 | Ryzen 5 7535HS (12 luồng), 16 GB RAM | DataNode, Worker | ~100 GB | Teammate chỉ chạy script dựng node + ingest |
| node-3 | i7-13650HX (20 luồng), 24 GB RAM | DataNode, Worker | ~100 GB | Executor được cấp nhiều RAM nhất |

- `.wslconfig` mỗi máy chừa ~4–6 GB RAM cho Windows; bộ nhớ executor đặt riêng theo từng node (design §6.1).
- Spark chạy **standalone**, driver ở **client mode** trên node-1. Job MapReduce của X2 chạy trên YARN khi bật profile `yarn`.

### 2.2. Cổng mạng cần mở trên giao diện Tailscale

Đây là cổng mặc định của Hadoop 3 / Spark / Kafka. Builder xác nhận lại theo phiên bản và image thực tế.

| Dịch vụ | Cổng | Ở node | Ghi chú |
|---|---|---|---|
| NameNode RPC (`fs.defaultFS`) | 8020 (một số image dùng 9000) | node-1 | Client và DataNode kết nối |
| NameNode Web UI | 9870 | node-1 | Kiểm tra DataNode, block |
| DataNode truyền dữ liệu / HTTP / IPC | 9866 / 9864 / 9867 | cả 3 | Đọc/ghi block, nhân bản |
| Spark Master | 7077 | node-1 | Worker đăng ký |
| Spark Master UI / Worker UI | 8080 / 8081 | node-1 / cả 3 | |
| Spark Driver + Block Manager | **đặt cố định** (`spark.driver.port`, `spark.blockManager.port`) | node-1 | Mặc định là cổng ngẫu nhiên, firewall sẽ chặn; executor ở node khác phải gọi ngược về driver |
| Spark History Server | 18080 | node-1 | Xem event log sau khi chạy |
| Kafka broker (X1) | 9092 | node-1 | |
| YARN ResourceManager RPC và UI (X2) | 8030–8033 / 8088 | node-1 | Bật bằng `open-firewall.ps1 -Yarn` |
| YARN NodeManager localizer, RPC và UI (X2) | 8040 / 8041 / 8042 | cả 3 | Dùng hostname Tailscale của từng node |
| MapReduce shuffle và ApplicationMaster RPC (X2) | 13562 / 10040–10055 | cả 3 | Reducer đọc dữ liệu từ map; client và task kết nối ApplicationMaster |

Các thiết lập mạng quan trọng:

- Cấu hình Hadoop/Spark dùng **IP hoặc hostname Tailscale** (MagicDNS), không dùng IP wifi vì IP wifi đổi theo mạng.
- Đặt `spark.driver.host` là IP Tailscale của node-1, nếu không executor có thể nhận được địa chỉ wifi nội bộ không truy cập được.
- Docker Desktop (`network_mode: host`) không bind được IP Tailscale: "host" của nó là VM riêng (có `192.168.65.x`, `172.17.0.1`, không có `100.x`), nên NameNode/Spark master báo `Cannot assign requested address`. Cụm vì vậy chạy **Docker Engine trong distro WSL Ubuntu với mirrored networking** (distro thấy `100.71.179.51` trên node-1); đo trên node-1 ngày 2026-11-16.
- Phương án dự phòng khi không nối được: Tailscale cài trong WSL → cuối cùng là nhiều container trên một máy, khi đó báo cáo phải ghi rõ là mô phỏng (FR-INF-5).

Tài liệu: W1, W2 (WSL networking, `.wslconfig`), DK2, DK4 (Docker WSL, host network), T3, T4, T6, T7 (Tailscale), H5 (Hadoop cluster setup), S3, S12 (Spark standalone, configuration).

---

## 3. Lưu trữ trên HDFS

```mermaid
flowchart LR
    subgraph RAW["/raw · dữ liệu thô"]
        RP[("ghcnh/psv/year=YYYY/")]
        RQ[("ghcnh/parquet/year=YYYY/")]
    end
    CUR[("/curated/ghcnh/<br/>country=XX/year=YYYY/")]
    FEA[("/features/vn_3h/<br/>ma trận + mask + thống kê")]
    FGL[("/features/global_3h/<br/>cho E5")]
    MOD[("/models/<br/>checkpoint")]
    PRD[("/predictions/")]

    RP --> CUR
    RQ --> CUR
    CUR --> FEA
    CUR --> FGL
    FEA --> PRD
    FGL --> PRD
    MOD --> PRD

    classDef store fill:#e3f2fd,stroke:#1565c0,color:#0d47a1
    class RP,RQ,CUR,FEA,FGL,MOD,PRD store
```

| Vùng | Định dạng | Phân vùng | Nhân bản | Ghi bởi | Đọc bởi |
|---|---|---|---|---|---|
| `/raw/ghcnh/{psv,parquet}/` | PSV, Parquet (nguyên bản NOAA) | `year=YYYY` | **1** cho các mức lớn chỉ dùng cho E2/E3; **2** cho phần dùng trong pipeline chính | Script ingest trên từng node | Spark làm sạch, Pandas baseline (E2), MapReduce (X2) |
| `/curated/ghcnh/` | Parquet | `country/year` | 2 | Spark làm sạch | Spark tạo tập |
| `/features/vn_3h/` | Parquet: ma trận thời gian × kênh, mask, file thống kê chuẩn hóa | không | 2 | Spark tạo tập | Export sang Kaggle; Spark dự báo |
| `/features/global_3h/` | Parquet, dạng dài (trạm, thời gian, kênh) | `country` | 1–2 | Spark tạo tập (bỏ bộ lọc quốc gia) | Spark dự báo phân tán (E5) |
| `/models/` | Checkpoint PyTorch + file cấu hình mô hình | theo mô hình/horizon | 2 | Tải về từ Kaggle/laptop | Spark executor |
| `/predictions/` | Parquet | theo mô hình/lần chạy | 1 | Spark dự báo | Đánh giá, dashboard |

- Phân vùng theo `country/year` thay vì `station/year` để tránh hàng chục nghìn file nhỏ làm nặng NameNode.
- Kết quả thí nghiệm (CSV/JSON nhỏ) **không** nằm trên HDFS mà nằm trong repo, mỗi file ghi thời điểm, commit hash, cấu hình, môi trường, số đo (FR-EXP-1).

Tài liệu: H2, H4 (HDFS design, `fsck`/`setrep`), S6, F1, F2 (Parquet).

---

## 4. Pipeline xử lý dữ liệu

### 4.1. Ingest phân tán

Mỗi node tự tải phần dữ liệu của mình và ghi vào HDFS từ chính node đó. HDFS đặt bản sao đầu tiên ở DataNode cục bộ, nên chỉ bản sao thứ hai phải đi qua internet (FR-ING-2).

```mermaid
sequenceDiagram
    autonumber
    participant S as Script ingest (node-k)
    participant N as NOAA (S3 API)
    participant NN as NameNode (node-1)
    participant DL as DataNode cục bộ (node-k)
    participant DR as DataNode khác

    S->>N: Liệt kê file (list-type=2, prefix=year/...)
    N-->>S: Danh sách file + kích thước
    S->>S: Lọc phần việc của node-k theo manifest, bỏ file đã có
    loop Mỗi file
        S->>N: Tải file
        N-->>S: PSV / Parquet
        S->>NN: Xin ghi /raw/...
        NN-->>S: Chọn DataNode: cục bộ trước
        S->>DL: Ghi block (bản sao 1, không qua mạng)
        opt Nhân bản 2
            DL->>DR: Chuyển block (bản sao 2, qua Tailscale)
        end
    end
    S->>S: Ghi manifest của mức dữ liệu (FR-ING-4)
```

### 4.2. Làm sạch và tạo tập dữ liệu

```mermaid
flowchart TD
    A[("/raw/ghcnh/")] --> B["Đọc PSV/Parquet<br/>chọn cột cần dùng"]

    subgraph CLEAN["Spark · làm sạch (FR-PRO-1)"]
        B --> C["Lọc theo cờ chất lượng<br/>_Quality_Code"]
        C --> D["Chọn 1 bản ghi / mốc<br/>theo thứ tự ưu tiên nguồn"]
        D --> E["Mã đặc biệt<br/>hướng gió 999 → gió lặng"]
        E --> F["Chuẩn hóa đơn vị<br/>thời gian UTC · loại trùng"]
    end

    F --> G[("/curated/ghcnh/")]

    subgraph BUILD["Spark · tạo tập (FR-PRO-2, FR-PRO-3)"]
        H{"Phạm vi?"}
        H -->|"Việt Nam"| I["Đưa về lưới 3 giờ<br/>sân bay: lấy giá trị gần mốc ±30 phút"]
        H -->|"Toàn cầu (E5)"| I2["Đưa về lưới 3 giờ<br/>mọi trạm"]
        I --> J["Lọc trạm ≥ 80% mốc hợp lệ"]
        J --> K["Thiếu ngắn ≤ 2 mốc: nội suy tuyến tính<br/>thiếu dài: mask = 0"]
        K --> L["Hướng gió → sin/cos<br/>z-score theo kênh, thống kê từ train"]
    end

    G --> H
    L --> M[("/features/vn_3h/")]
    I2 --> N[("/features/global_3h/")]
    M --> O["Export Kaggle Dataset / local<br/>(FR-PRO-5)"]
    G --> P["Thống kê mô tả dataset<br/>(FR-PRO-4)"]

    classDef store fill:#e3f2fd,stroke:#1565c0,color:#0d47a1
    classDef proc fill:#fff3e0,stroke:#ef6c00,color:#e65100
    classDef ml fill:#f3e5f5,stroke:#7b1fa2,color:#4a148c
    class A,G,M,N store
    class B,C,D,E,F,H,I,I2,J,K,L,P proc
    class O ml
```

**Tập Việt Nam sau xử lý** (PRD §5.3):

| Thuộc tính | Giá trị |
|---|---|
| Trạm | ~30 (≈7 sân bay + ≈26 synop) |
| Bước | 3 giờ, 2010–2025, ~46–47 nghìn mốc/trạm |
| Kênh/trạm | nhiệt độ, điểm sương, độ ẩm, áp suất (sân bay: altimeter), tốc độ gió, sin/cos hướng gió, tầm nhìn (~7–8) |
| Tổng kênh | ~200–240 |
| Chia tập | train 2010–2021 · val 2022–2023 · test 2024–2025 |

Cửa sổ trượt cho **huấn luyện** được tạo trong DataLoader của PyTorch từ ma trận này, không tạo sẵn bằng Spark (tạo sẵn làm dữ liệu phình ~96 lần). Spark chỉ tạo cửa sổ cho **dự báo** và **streaming**.

Tài liệu: D5–D8 (GHCNh), S5, S6 (Spark SQL, Parquet), S11 (tuning, data locality).

---

## 5. Mô hình

### 5.1. Cấu trúc iTransformer

iTransformer "đảo" Transformer: mỗi **biến** (cả chuỗi look-back của nó) là một token, attention học quan hệ giữa các biến, FFN học đặc trưng theo thời gian của từng biến.

```mermaid
flowchart TB
    X["Đầu vào: N kênh × 96 bước"] --> NORM["Chuẩn hóa theo từng kênh"]
    NORM --> EMB["Inverted Embedding<br/>mỗi kênh: 96 giá trị → 1 token d_model"]
    EMB --> T["N token"]

    subgraph BLOCK["Lặp L lớp"]
        direction TB
        ATT["Self-Attention giữa các token<br/>= tương quan giữa các biến"] --> LN1["LayerNorm"]
        LN1 --> FFN["Feed-Forward<br/>đặc trưng thời gian của từng biến"] --> LN2["LayerNorm"]
    end

    T --> ATT
    LN2 --> PROJ["Projection: token → H bước dự báo"]
    PROJ --> DEN["Đảo chuẩn hóa"]
    DEN --> Y["Đầu ra: N kênh × H bước"]

    classDef ml fill:#f3e5f5,stroke:#7b1fa2,color:#4a148c
    class X,NORM,EMB,T,ATT,LN1,FFN,LN2,PROJ,DEN,Y ml
```

### 5.2. Ba mô hình so sánh trên dữ liệu Việt Nam

Khác biệt nằm ở **cái gì là một token** và mô hình được nhìn thấy những gì (FR-ML-3 đến FR-ML-5).

```mermaid
flowchart TB
    subgraph A["Baseline A · iTransformer theo trạm"]
        direction LR
        A1["Trạm s<br/>~8 kênh"] --> A2["~8 token<br/>chỉ biến của trạm s"] --> A3["Attention<br/>trong 1 trạm"] --> A4["Dự báo trạm s"]
    end

    subgraph B["Baseline B · DLinear"]
        direction LR
        B1["Từng kênh riêng"] --> B2["Tách trend<br/>+ seasonal"] --> B3["2 lớp<br/>tuyến tính"] --> B4["Dự báo kênh đó"]
    end

    subgraph P["Proposed · iTransformer gộp trạm"]
        direction LR
        P1["Tất cả ~30 trạm<br/>× ~8 kênh"] --> P2["~240 token<br/>token = trạm × biến"] --> P3["Attention giữa mọi trạm<br/>tương quan không gian"] --> P4["Dự báo<br/>cả mạng trạm"]
    end

    A ~~~ B ~~~ P

    classDef ml fill:#f3e5f5,stroke:#7b1fa2,color:#4a148c
    class A1,A2,A3,A4,B1,B2,B3,B4,P1,P2,P3,P4 ml
```

| | Baseline A | Baseline B | Proposed |
|---|---|---|---|
| Token / đơn vị | biến của một trạm | một kênh | cặp trạm × biến |
| Nhìn thấy trạm khác | Không | Không | Có |
| Chi phí attention | nhỏ (~8 token) | không có attention | lớn hơn (~240 token) |
| Dùng được cho trạm ngoài Việt Nam (E5) | Có | Có | Không |

**Giao thức chung** (FR-ML-6, FR-ML-7):

- Look-back 96 bước (12 ngày); horizon 8 / 16 / 40 / 56 bước (1 / 2 / 5 / 7 ngày).
- Cùng split, cùng chuẩn hóa, cùng cách điền đầu vào cho cả ba mô hình.
- Loss và metric chỉ tính trên điểm có quan trắc thật:

```mermaid
flowchart LR
    YH["Dự báo ŷ"] --> DIFF["(ŷ − y)²"]
    Y["Giá trị thật y"] --> DIFF
    DIFF --> MUL["× mask"]
    M["mask<br/>1 = quan trắc thật<br/>0 = thiếu"] --> MUL
    MUL --> SUM["Σ / Σ mask"]
    SUM --> LOSS["MSE có mask"]

    classDef ml fill:#f3e5f5,stroke:#7b1fa2,color:#4a148c
    class YH,Y,DIFF,MUL,M,SUM,LOSS ml
```

Trên Weather benchmark (không có dữ liệu thiếu), giữ nguyên code gốc với giao thức paper: look-back 96, horizon 96 / 192 / 336 / 720.

Tài liệu: P1, P2, P4 (paper), C1, C2, C3 (code).

---

## 6. Vòng đời mô hình: huấn luyện ngoài cụm, dự báo trong cụm

```mermaid
sequenceDiagram
    autonumber
    participant SP as Spark (cụm)
    participant H as HDFS
    participant N1 as node-1
    participant K as Kaggle / RTX 3070
    participant R as Repo (results/)

    SP->>H: Ghi /features/vn_3h/
    N1->>H: Đọc tập Việt Nam
    N1->>K: Upload Kaggle Dataset (hoặc dùng local)
    K->>K: Huấn luyện A / B / Proposed<br/>đo thời gian/epoch, bộ nhớ GPU (E4)
    K-->>N1: Checkpoint + cấu hình + log
    N1->>H: Ghi /models/
    N1->>R: Ghi file kết quả độ chính xác + chi phí
    SP->>H: Đọc /models/ + cửa sổ dự báo
    SP->>H: Ghi /predictions/
    SP->>R: Ghi throughput / latency (E5)
```

Checkpoint phải nạp được trên **CPU** trong Spark executor và dùng lại được cho streaming (FR-ML-9). Tài liệu: PT3, PT4, PT5 (serialization, `torch.save`, `torch.export`), KG2, KG5 (Kaggle Datasets, Kaggle API).

---

## 7. Dự báo phân tán (batch)

Mỗi executor nạp checkpoint **một lần** rồi xử lý cửa sổ theo lô bằng `mapInPandas` (FR-SRV-1). Đây là phần cải tiến về hệ thống.

```mermaid
flowchart LR
    F[("/features/*_3h/")] --> DRV["Driver (node-1)<br/>tạo cửa sổ 96 bước<br/>chia partition theo trạm"]
    M[("/models/")] -.->|"broadcast đường dẫn"| DRV

    DRV --> E1["Executor node-1<br/>nạp model 1 lần<br/>dự báo theo lô"]
    DRV --> E2["Executor node-2<br/>nạp model 1 lần<br/>dự báo theo lô"]
    DRV --> E3["Executor node-3<br/>nạp model 1 lần<br/>dự báo theo lô"]

    E1 --> O[("/predictions/")]
    E2 --> O
    E3 --> O

    classDef store fill:#e3f2fd,stroke:#1565c0,color:#0d47a1
    classDef proc fill:#fff3e0,stroke:#ef6c00,color:#e65100
    class F,M,O store
    class DRV,E1,E2,E3 proc
```

**Thí nghiệm E5** chạy trên `/features/global_3h/` (hàng nghìn trạm) với mô hình theo trạm (Baseline A, DLinear), vì tập Việt Nam quá nhỏ để Spark có lợi:

```mermaid
flowchart LR
    S1["Ít trạm"] --> R1["1 tiến trình Python nhanh hơn<br/>chi phí khởi tạo Spark lớn"]
    S2["Số trạm tăng dần"] --> R2["Điểm hòa vốn"]
    S3["Hàng nghìn trạm"] --> R3["Spark 2–3 node nhanh hơn<br/>throughput tăng theo số node"]
    R1 --> R2 --> R3

    classDef proc fill:#fff3e0,stroke:#ef6c00,color:#e65100
    class S1,S2,S3,R1,R2,R3 proc
```

Đây là giả thuyết cần đo, không phải kết quả. Báo cáo phải đưa số thật và chỉ ra điểm hòa vốn thực tế.

Tài liệu: S7, S8 (Arrow, `mapInPandas`), S11, S13 (tuning, monitoring).

---

## 8. Dự báo gần thời gian thực (X1)

Phát lại dữ liệu test qua Kafka như thể quan trắc mới đến. Spark Structured Streaming giữ 96 mốc gần nhất cho mỗi trạm và phát dự báo mỗi khi có mốc mới (FR-SRV-3).

```mermaid
sequenceDiagram
    autonumber
    participant P as Producer phát lại<br/>(dữ liệu test 2024–2025)
    participant K as Kafka topic<br/>observations
    participant SS as Spark Structured Streaming
    participant ST as State theo trạm<br/>(96 mốc gần nhất)
    participant MD as Mô hình (CPU)
    participant OUT as Kết quả + dashboard

    loop Mỗi mốc 3 giờ (tăng tốc theo hệ số phát lại)
        P->>K: Gửi quan trắc mới, gắn thời điểm gửi
        SS->>K: Đọc micro-batch
        SS->>ST: Cập nhật cửa sổ của từng trạm
        ST-->>SS: Cửa sổ đủ 96 mốc
        SS->>MD: Dự báo theo lô
        MD-->>SS: H bước tiếp theo
        SS->>OUT: Ghi dự báo, gắn thời điểm xong
    end
    Note over P,OUT: Latency đầu-cuối = thời điểm xong − thời điểm gửi (E7)
```

Tài liệu: P8, S9, S10 (Structured Streaming, Kafka integration), K1, K2 (Kafka).

---

## 9. MapReduce so với Spark (X2)

Cùng một job thống kê (ví dụ: đếm bản ghi và tỷ lệ thiếu theo trạm/năm) chạy bằng hai cách trên cùng dữ liệu (FR-SRV-4, E8).

```mermaid
flowchart LR
    RAW[("/raw/ghcnh/")] --> MR["MapReduce · Hadoop Streaming<br/>map: trạm, năm → 1, thiếu<br/>reduce: cộng dồn"]
    RAW --> SPK["Spark<br/>groupBy trạm, năm · agg"]
    MR --> CMP["So sánh thời gian<br/>+ kiểm tra kết quả giống nhau"]
    SPK --> CMP

    classDef store fill:#e3f2fd,stroke:#1565c0,color:#0d47a1
    classDef proc fill:#fff3e0,stroke:#ef6c00,color:#e65100
    classDef ext fill:#f5f5f5,stroke:#9e9e9e,color:#616161,stroke-dasharray:5 5
    class RAW store
    class SPK proc
    class MR,CMP ext
```

Cần YARN để chạy MapReduce. Tài liệu: P5, H6, H7, H8.

---

## 10. Thí nghiệm gắn với thành phần nào

```mermaid
flowchart LR
    subgraph STORE["Lưu trữ"]
        E1["E1 · PSV vs Parquet"]
    end
    subgraph PROC["Xử lý"]
        E2["E2 · Pandas vs Spark<br/>1 → 5 → 20 → 80 GB"]
        E3["E3 · Spark 1/2/3 node"]
        E8["E8 · MapReduce vs Spark"]
    end
    subgraph MLG["Mô hình"]
        E4["E4 · chi phí huấn luyện"]
        E6["E6 · độ chính xác ↔ tốc độ"]
    end
    subgraph SERVE["Dự báo"]
        E5["E5 · dự báo phân tán"]
        E7["E7 · batch vs streaming"]
    end

    classDef store fill:#e3f2fd,stroke:#1565c0,color:#0d47a1
    classDef proc fill:#fff3e0,stroke:#ef6c00,color:#e65100
    classDef ml fill:#f3e5f5,stroke:#7b1fa2,color:#4a148c
    classDef ext fill:#f5f5f5,stroke:#9e9e9e,color:#616161,stroke-dasharray:5 5
    class E1 store
    class E2,E3,E5 proc
    class E4,E6 ml
    class E7,E8 ext
```

| Mã | Chạy ở đâu | Đo bằng gì |
|---|---|---|
| E1 | Spark trên cụm, đọc `/raw/` | Kích thước trên HDFS (`hdfs dfs -du`), thời gian job |
| E2 | Pandas trên node-1 (đĩa cục bộ) và Spark trên cụm, cùng job làm sạch | Thời gian, điểm Pandas hết RAM, psutil |
| E3 | Spark với 1 / 2 / 3 worker | Thời gian, speedup, CPU/RAM từng node, điều kiện mạng |
| E4 | Kaggle / RTX 3070 | Thời gian/epoch, bộ nhớ GPU đỉnh, số tham số |
| E5 | 1 tiến trình Python vs Spark 1 / 2 / 3 node trên `/features/global_3h/` | Throughput (cửa sổ/giây), latency/lô |
| E6 | Tổng hợp từ E4, E5 và kết quả độ chính xác | Biểu đồ MSE theo thời gian |
| E7 | Kafka + Structured Streaming | Latency đầu-cuối, throughput |
| E8 | MapReduce trên YARN vs Spark | Thời gian |

- Mỗi cấu hình chạy ≥ 3 lần, báo cáo trung bình ± độ lệch chuẩn, lần chạy đầu ghi riêng (FR-EXP-3).
- CPU/RAM thu bằng công cụ có log: psutil, `docker stats`, Spark event log (PS1, DK7, S13).

---

## 11. Thành phần phần mềm

Nhóm module logic của repo. Tên thư mục cụ thể do builder quyết (design §11).

```mermaid
flowchart TB
    subgraph INFRA["Hạ tầng"]
        direction TB
        I1["Compose cho từng vai trò node"]
        I2["Script dựng node · .wslconfig · firewall"]
        I3["Hướng dẫn cho teammate"]
    end
    subgraph DATA["Dữ liệu"]
        direction TB
        D1["Ingest NOAA + manifest"]
        D2["Job Spark làm sạch"]
        D3["Job Spark tạo tập VN / toàn cầu"]
        D4["Thống kê mô tả"]
    end
    subgraph MLM["Mô hình"]
        direction TB
        M1["Code gốc: iTransformer, TSLib<br/>(submodule / vendored)"]
        M2["Phần nhóm viết: dataset VN,<br/>loss/metric có mask, Proposed"]
        M3["Huấn luyện + đánh giá<br/>notebook Kaggle"]
    end
    subgraph SRV["Dự báo"]
        direction TB
        S1["Dự báo phân tán mapInPandas"]
        S2["Streaming: producer + job (X1)"]
        S3["Job MapReduce (X2)"]
    end
    subgraph EXP["Thí nghiệm"]
        direction TB
        X1["Runner E1–E8"]
        X2["Thu CPU/RAM + môi trường"]
        X3["Ghi file kết quả + vẽ biểu đồ"]
    end

    INFRA --> DATA --> MLM --> SRV
    DATA --> EXP
    MLM --> EXP
    SRV --> EXP

    classDef store fill:#e3f2fd,stroke:#1565c0,color:#0d47a1
    classDef proc fill:#fff3e0,stroke:#ef6c00,color:#e65100
    classDef ml fill:#f3e5f5,stroke:#7b1fa2,color:#4a148c
    classDef ext fill:#f5f5f5,stroke:#9e9e9e,color:#616161,stroke-dasharray:5 5
    class I1,I2,I3,D1,D2,D3,D4,S1,X1,X2,X3 proc
    class M1,M2,M3 ml
    class S2,S3 ext
```

Code gốc (M1) và phần nhóm tự viết (M2 trở đi) phải tách bạch trong repo và báo cáo (NFR-7). Dữ liệu, checkpoint, log lớn không commit (NFR-6).

---

## 12. Lộ trình dựng hệ thống

```mermaid
flowchart LR
    P1["1 · Tái hiện<br/>Weather"] --> P2["2 · HDFS + Spark<br/>một máy"]
    P2 --> P3["3 · Pipeline<br/>tập Việt Nam"]
    P3 --> P4["4 · A / B / Proposed<br/>E4, E6"]
    P4 --> P5["5 · Cụm 3 máy<br/>E1, E2, E3"]
    P5 --> P6["6 · Dự báo phân tán<br/>E5"]
    P6 --> P7["7 · Streaming<br/>X1, E7"]
    P7 --> P8["8 · MapReduce X2, E8<br/>Vùng dày trạm X3"]
    P8 --> P9["9 · Báo cáo<br/>≥ 45 trang"]
    P6 --> P9

    classDef proc fill:#fff3e0,stroke:#ef6c00,color:#e65100
    classDef ext fill:#f5f5f5,stroke:#9e9e9e,color:#616161,stroke-dasharray:5 5
    class P1,P2,P3,P4,P5,P6,P9 proc
    class P7,P8 ext
```

Giai đoạn 1–6 là phần lõi. Giai đoạn 7–8 vẫn trong phạm vi, làm sau phần lõi; kiến trúc phần lõi (checkpoint chạy được trên CPU, cửa sổ dự báo tạo bằng Spark) đã chừa sẵn chỗ cho chúng.

---

## 13. Quyết định kiến trúc chính

| # | Quyết định | Lý do | Đánh đổi |
|---|---|---|---|
| AD-1 | Cụm 3 laptop thật nối qua Tailscale | 3 máy ở 3 mạng wifi khác nhau; cần cụm nhiều node thật | Băng thông giữa node thấp; phải phân tích ảnh hưởng trong E3 |
| AD-2 | Docker `network_mode: host` + WSL mirrored networking | Hadoop/Spark cần địa chỉ ổn định, truy cập được giữa các máy | Phải quản lý cổng và firewall thủ công |
| AD-3 | Ingest từ chính từng node | Bản sao đầu tiên ghi cục bộ, giảm dữ liệu qua internet | Cần chia manifest cho từng node |
| AD-4 | Nhân bản 1 cho dữ liệu thô E2/E3, 2 cho phần còn lại | Tiết kiệm ổ và băng thông, vẫn chịu lỗi cho dữ liệu quan trọng | Dữ liệu thô E2/E3 mất nếu node tắt hẳn (tải lại được từ NOAA) |
| AD-5 | Phân vùng `country/year` | Tránh quá nhiều file nhỏ trên NameNode | Đọc một trạm phải lọc trong partition |
| AD-6 | Bước 3 giờ, không nội suy lên 1 giờ | ~26/30 trạm Việt Nam chỉ đo 3 giờ một lần | Ít mốc hơn dữ liệu theo giờ |
| AD-7 | Mask cho khoảng thiếu dài | Loại cửa sổ có chỗ thiếu sẽ làm mất gần hết dữ liệu của Proposed | Phải sửa loss/metric so với code gốc |
| AD-8 | Huấn luyện ngoài cụm (Kaggle / RTX 3070) | Cụm không có GPU; Spark không phù hợp để huấn luyện deep learning | Phải export dữ liệu và đưa checkpoint về |
| AD-9 | Cửa sổ huấn luyện tạo trong DataLoader, cửa sổ dự báo tạo bằng Spark | Tạo sẵn cửa sổ huấn luyện làm dữ liệu phình ~96 lần | Hai nơi tạo cửa sổ phải dùng cùng quy tắc |
| AD-10 | E5 đo trên trạm toàn cầu | Tập Việt Nam quá nhỏ để thấy lợi ích của Spark | Proposed không tham gia E5 |
| AD-11 | Spark standalone, driver client mode trên node-1 | Đơn giản nhất cho cụm 3 máy | Phải cố định cổng driver; chuyển YARN nếu làm X2 |
