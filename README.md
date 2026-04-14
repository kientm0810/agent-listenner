# SNMP Trap Listener

Agent lắng nghe SNMP Trap v1 và v2c từ các thiết bị mạng, decode và xuất kết quả ra stdout, file, hoặc Kafka.

## Yêu cầu

| Công cụ | Version |
|---------|---------|
| Docker | >= 24.x |
| Docker Compose | >= 2.x |
| `snmptrap` (tuỳ chọn để test thủ công) | `apt install snmp` / `brew install net-snmp` |

---

## Cấu trúc repo

```
snmp-trap/
├── cmd/snmptrap/          # Entry point (main.go)
├── snmp-trap/             # Core package: Receiver, Decoder, App, Config
│   ├── app.go
│   ├── receiver.go
│   ├── decoder.go
│   ├── types.go
│   ├── config.go
│   ├── Dockerfile         # Build image
│   ├── init-kafka-traps.sh
│   └── test-suite.sh      # Script gửi test traps
├── format/json/           # JSON formatter
├── plugin/                # Transport interface
│   └── transport/
│       ├── kafka/         # Kafka transport
│       └── file/          # File transport
├── models/                # Shared data models (SNMPMetric, Device…)
├── snmp/decoder/          # SNMP PDU decoder, value conversion
├── internal/noop/         # No-op writer helper
├── docker-compose.traps.yml
└── go.mod
```

---

## Bước 1 — Clone và kiểm tra project

```bash
git clone <repo-url> snmp-trap
cd snmp-trap

# Đảm bảo go.mod tồn tại
ls go.mod
```

---

## Bước 2 — Build Docker image

Build image từ thư mục gốc của repo (vì `go.mod` nằm ở đây):

```bash
# Build image từ root repo
docker build \
  -f snmp-trap/Dockerfile \
  -t snmp-trap-listener:latest \
  .
```

> **Lưu ý**: Build context phải là `.` (root repo chứa `go.mod`), không phải `snmp-trap/`.

Kiểm tra image đã build:

```bash
docker images | grep snmp-trap-listener
```

---

## Bước 3 — Chạy nhanh (Standalone, không cần Kafka)

Cách nhanh nhất để test — chỉ cần một container, output ra stdout:

```bash
docker run --rm \
  --name snmp-trap-test \
  -p 1620:162/udp \
  -p 9081:9081 \
  snmp-trap-listener:latest \
  -listen.ip 0.0.0.0 \
  -listen.port 162 \
  -output.stdout \
  -log.level debug
```

Giải thích các flag:

| Flag | Ý nghĩa |
|------|---------|
| `-listen.ip 0.0.0.0` | Lắng nghe trên tất cả interfaces |
| `-listen.port 162` | Port SNMP trap trong container |
| `-output.stdout` | In JSON ra terminal (bắt buộc có ít nhất 1 output) |
| `-log.level debug` | Log chi tiết để debug |

Port mapping:
- `1620` (host) → `162/udp` (container) — gửi trap đến `localhost:1620`
- `9081` (host) → `9081` (container) — health check HTTP

---

## Bước 4 — Gửi test trap thủ công

Mở terminal mới, gửi trap đến `localhost:1620`:

### SNMPv2c traps

```bash
# Cold start trap
snmptrap -v 2c -c public localhost:1620 0 \
  1.3.6.1.6.3.1.1.5.1

# Link up trap (kèm varbinds)
snmptrap -v 2c -c public localhost:1620 0 \
  1.3.6.1.6.3.1.1.5.4 \
  1.3.6.1.2.1.2.2.1.2.1 s "eth0" \
  1.3.6.1.2.1.2.2.1.1.1 i 1

# Trap với hostname
snmptrap -v 2c -c public localhost:1620 0 \
  1.3.6.1.6.3.1.1.4.1.0 \
  1.3.6.1.2.1.1.5.0 s "router-01"
```

### SNMPv1 trap

```bash
snmptrap -v 1 -c public localhost:1620 \
  1.3.6.1.4.1.9 \
  192.168.1.100 \
  6 \
  0 \
  0 \
  1.3.6.1.2.1.1.5.0 s "cisco-router"
```

Kết quả hiển thị trong terminal đang chạy container (JSON):

```json
{
  "timestamp": "2026-04-13T22:30:00.123Z",
  "device": {
    "ip_address": "172.17.0.1",
    "snmp_version": "v2c"
  },
  "metrics": [
    {
      "oid": "1.3.6.1.2.1.1.5.0",
      "name": "1.3.6.1.2.1.1.5.0",
      "value": "router-01",
      "type": "70"
    }
  ],
  "metadata": {
    "poll_status": "success"
  }
}
```

---

## Bước 5 — Chạy đầy đủ với Kafka (docker-compose)

### 5.1 Khởi động toàn bộ stack

```bash
# Khởi động: Kafka + Kafka UI + Init + SNMP Listener
docker compose -f docker-compose.traps.yml up -d
```

Kiểm tra trạng thái các container:

```bash
docker compose -f docker-compose.traps.yml ps
```

Output mong đợi:

```
NAME                     STATUS          PORTS
snmp-trap-kafka          running (healthy)   0.0.0.0:9092->9092/tcp
snmp-trap-kafka-ui       running             0.0.0.0:8081->8080/tcp
snmp-trap-listener       running (healthy)   0.0.0.0:1620->162/udp, 0.0.0.0:9081->9081/tcp
```

### 5.2 Xem log listener

```bash
docker compose -f docker-compose.traps.yml logs -f snmptrap
```

### 5.3 Kiểm tra health check

```bash
curl http://localhost:9081/health
```

### 5.4 Mở Kafka UI

Truy cập: **http://localhost:8081**

- Chọn cluster `snmp-trap-cluster`
- Vào **Topics** → `snmp-traps` để xem messages

---

## Bước 6 — Gửi test trap vào stack Kafka

Sau khi stack đang chạy (Bước 5), gửi trap từ host:

```bash
# Gửi tới listener đang chạy (port 1620 trên host)
snmptrap -v 2c -c public localhost:1620 0 \
  1.3.6.1.6.3.1.1.5.1

# Kiểm tra log listener nhận được trap
docker compose -f docker-compose.traps.yml logs snmptrap | tail -20

# Kiểm tra message trên Kafka
docker exec snmp-trap-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic snmp-traps \
  --from-beginning \
  --max-messages 5
```

---

## Bước 7 — Chạy test suite tự động

Container `snmp-tester` có sẵn script test đầy đủ:

```bash
# Test cơ bản (v2c traps)
docker compose -f docker-compose.traps.yml run --rm snmp-tester test-basic

# Test v1 traps
docker compose -f docker-compose.traps.yml run --rm snmp-tester test-v1

# Test v2c với nhiều varbinds
docker compose -f docker-compose.traps.yml run --rm snmp-tester test-v2c

# Load test nhẹ (~100 traps)
docker compose -f docker-compose.traps.yml run --rm snmp-tester load-light

# Load test trung bình (~1000 traps)
docker compose -f docker-compose.traps.yml run --rm snmp-tester load-medium

# Load test nặng (~10000 traps, parallel)
docker compose -f docker-compose.traps.yml run --rm snmp-tester load-heavy

# Chạy tất cả tests
docker compose -f docker-compose.traps.yml run --rm snmp-tester all
```

---

## Bước 8 — Dừng và dọn dẹp

```bash
# Dừng tất cả containers
docker compose -f docker-compose.traps.yml down

# Dừng và xóa volumes (Kafka data)
docker compose -f docker-compose.traps.yml down -v
```

---

## Cấu hình flags đầy đủ

```
SNMP Trap Listener — flags:

  -listen.ip string
        Địa chỉ IP lắng nghe (default "0.0.0.0")

  -listen.port int
        UDP port SNMP trap (default 162, cần root hoặc CAP_NET_BIND_SERVICE)

  -workers int
        Số goroutine decode song song (default 10)

  -kafka.brokers string
        Kafka broker addresses, VD: "localhost:9092"
        (bắt buộc nếu dùng Kafka output)

  -kafka.topic string
        Kafka topic (default "snmp-traps")

  -output.file string
        Đường dẫn file output (VD: /var/log/traps.jsonl)

  -output.stdout
        In JSON ra stdout

  -log.level string
        Log level: debug | info | warn | error (default "info")
```

> **Bắt buộc**: phải có ít nhất một trong `-kafka.brokers`, `-output.file`, hoặc `-output.stdout`.

---

## Build từ source (không dùng Docker)

```bash
# Cài Go 1.21+
go version

# Build binary
go build -o snmptrap ./cmd/snmptrap

# Chạy (cần root hoặc sudo cho port 162)
sudo ./snmptrap \
  -listen.ip 0.0.0.0 \
  -listen.port 162 \
  -output.stdout \
  -log.level debug

# Hoặc dùng port > 1024 (không cần root)
./snmptrap \
  -listen.ip 0.0.0.0 \
  -listen.port 1620 \
  -output.stdout \
  -log.level debug
```

---

## Troubleshooting

### ❌ "permission denied" khi bind port 162

Port dưới 1024 cần quyền root. Trong Docker đã được xử lý tự động qua `cap_add: NET_BIND_SERVICE`. Khi chạy local:

```bash
# Cách 1: sudo
sudo ./snmptrap -listen.port 162 -output.stdout

# Cách 2: dùng port khác (không cần root)
./snmptrap -listen.port 1620 -output.stdout
```

### ❌ "One output required" → app exit ngay

```
ERROR: One output required: -kafka.brokers, -output.file, or -output.stdout
```

Phải truyền ít nhất một flag output. Ví dụ:

```bash
./snmptrap -listen.port 1620 -output.stdout
```

### ❌ Không thấy trap trong log

1. Kiểm tra port đang lắng nghe:
   ```bash
   # Từ host
   ss -ulnp | grep 1620
   ```

2. Bật log level debug để xem chi tiết:
   ```bash
   -log.level debug
   ```

3. Kiểm tra trap gửi đúng địa chỉ và port:
   ```bash
   # Test với port 1620 (nếu dùng mapping host→container)
   snmptrap -v 2c -c public localhost:1620 0 1.3.6.1.6.3.1.1.5.1
   ```

### ❌ Kafka container chưa healthy

```bash
# Xem log Kafka
docker compose -f docker-compose.traps.yml logs kafka

# Chờ Kafka sẵn sàng rồi mới start listener
docker compose -f docker-compose.traps.yml up -d kafka
docker compose -f docker-compose.traps.yml ps kafka
# Đợi status = "healthy" rồi:
docker compose -f docker-compose.traps.yml up -d snmptrap
```

---

## Pipeline Architecture

```
UDP:162
  │
  ▼
[Receiver]          ← 1 goroutine, raw bytes → RawTrap channel
  │
  ▼
[Decoder × N]       ← N worker goroutines, RawTrap → SNMPMetric
  │
  ▼
[JSON Formatter]    ← 1 goroutine, SNMPMetric → []byte JSON
  │
  ▼
[Transport]
  ├── stdout
  ├── file (rotating)
  └── kafka (batched)
```

Xem thêm chi tiết trong [`architecture-overview.md`](snmp-trap/architecture-overview.md).

---

## License

Xem [`LICENSE.txt`](LICENSE.txt)
