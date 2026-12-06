# message-broker

Message Broker trung tâm (Team 2) cho hệ thống phân tán của lớp. Hợp đồng API nằm ở
[`docs/swagger.yaml`](docs/swagger.yaml).

> **Các nhóm Agent muốn kết nối:** broker đang chạy tại `http://103.81.84.102:8080`.
> Đọc [**Hướng dẫn kết nối**](docs/HUONG-DAN-KET-NOI.md) và dùng agent mẫu
> [`examples/python/agent.py`](examples/python/agent.py).
> Xem hai agent mẫu nói chuyện với nhau qua broker: [`DEMO.md`](DEMO.md).

## Chạy nhanh bằng Docker

```bash
docker compose up --build
```

| Service    | Cổng | Vai trò                                                    |
|------------|------|------------------------------------------------------------|
| `broker`   | 8080 | Message Broker                                             |
| `agent-b`  | 8081 | Agent nhận giả lập: tự ACK, lọc trùng, thống kê ở `/stats` |
| `registry` | 8082 | Service Registry giả lập (thay cho Team 1 khi chạy thử)    |

Gửi thử một tin:

```bash
curl -X POST localhost:8080/send -H 'Content-Type: application/json' -H 'X-Trace-Id: demo-1' \
  -d '{"message_id":"m1","timestamp":"2026-11-09T07:00:00Z","from":"agent_A","to":"agent_B","type":"request","payload":{"hello":"world"}}'
curl localhost:8081/stats
```

Chạy trên server thật (chỉ broker, tắt Fault Injection): xem [`DEPLOY.md`](DEPLOY.md).

## Chạy không cần Docker

```bash
go run ./cmd/mock-agent-b   # terminal 1
go run .                    # terminal 2: mặc định gửi agent_B tới localhost:8081
```

Muốn thử định tuyến qua registry thì chạy thêm `go run ./cmd/mock-registry` và khởi động
broker với `REGISTRY_LOOKUP_URL='http://localhost:8082/agents/{agent_id}'`.

## Cấu hình broker

| Biến môi trường       | Mặc định                                        | Ý nghĩa |
|-----------------------|-------------------------------------------------|---------|
| `BROKER_ADDR`         | `:8080`                                         | Địa chỉ lắng nghe |
| `RETRY_INTERVAL`      | `5s`                                            | Chờ ACK bao lâu trước khi gửi lại |
| `AGENT_ROUTES`        | `agent_B=http://localhost:8081/webhook/receive` | Bảng định tuyến tĩnh `id=url,id=url`; `id=pull` (hoặc `id=https://pull.invalid`) cho agent chỉ kéo tin; đặt rỗng để chỉ dùng registry |
| `REGISTRY_LOOKUP_URL` | (trống)                                         | URL tra cứu registry, phải chứa `{agent_id}` |
| `REGISTRY_CACHE_TTL`  | `30s`                                           | Thời gian cache kết quả registry (`0s` = không cache) |
| `FAULT_INJECTION`     | `false`                                         | Bật API `/admin/fault` |
| `STORAGE_BACKEND`     | `memory`                                        | `memory` hoặc `postgres` |
| `DATABASE_URL`        | (trống)                                         | PostgreSQL URL, bắt buộc khi `STORAGE_BACKEND=postgres` |

## Trạng thái delivery và TTL

- `POST /send` nhận message idempotent theo `message_id`; gửi lại cùng ID với nội dung
  khác trả `409`.
- `GET /messages/{message_id}` xem trạng thái `Pending`, `Delivered` hoặc `DeadLetter`,
  cùng Trace ID và số lần broker đã giao.
- `ttl` được tính từ `timestamp`; `ttl=0` hoặc bỏ trống nghĩa là không hết hạn. Message
  quá hạn không được giao tiếp, ACK bị từ chối và message được chuyển vào dead-letter
  queue, xem qua `GET /dead-letter?limit=100`.
- Queue mặc định dùng RAM để `go run .` thuận tiện cho phát triển; dữ liệu mất khi broker
  khởi động lại. Cả hai Docker Compose stack đều dùng PostgreSQL với volume bền vững.
  PostgreSQL tự áp dụng migration khi broker khởi động; `/readyz` kiểm tra kết nối database.
  Trên server, đổi `POSTGRES_PASSWORD` trong `.env` trước khi triển khai.

## Định tuyến

Người nhận (trường `to`) lấy tin theo một trong hai cách:

- **Kéo về (`GET /receive?agent_id=..&wait=20`)**: agent tự hỏi broker, không cần IP public. Trong lúc
  agent đang kéo tin (và 60 giây sau lần kéo cuối), worker không gọi webhook của agent đó. Tin kéo về
  vẫn phải ACK; chưa ACK thì sau `RETRY_INTERVAL` tin lại nằm trong lần kéo tiếp theo.
- **Webhook**: broker tra địa chỉ theo thứ tự `AGENT_ROUTES` trước, sau đó tới Service Registry, rồi
  POST tin tới đó và thử lại sau `RETRY_INTERVAL` cho tới khi có ACK hoặc message hết TTL.

`POST /send` trả `404` nếu người nhận không có ở đâu cả: không có trong `AGENT_ROUTES`, không có trong
Registry (hoặc Registry ghi `status: UNREGISTERED`), và không đang kéo tin. Nếu Registry đang lỗi,
broker vẫn nhận tin (`202`) và thử lại sau.

**API của Team 1 (Agent Registry, [HPHind110/agent-registry](https://github.com/HPHind110/agent-registry)):**
đặt `REGISTRY_LOOKUP_URL=https://103-180-134-53.sslip.io/v1/agents/{agent_id}` (đang dùng trên server).
Broker đọc trường `endpoint` (ưu tiên `webhook_url` nếu có) và `status`; `404` hoặc `UNREGISTERED`
nghĩa là agent không tồn tại. Agent không có webhook đăng ký `endpoint` là `https://pull.invalid`
(Registry bắt buộc có endpoint): broker không đẩy tin mà giữ tin cho agent kéo về, và không tính đó
là một lần gửi.
Nếu Team 1 đổi định dạng, chỉ cần sửa `parseRegistryResponse` trong
[`routing/resolver.go`](routing/resolver.go).

## Fault Injection (kiểm thử ACK và Retry)

Khi `FAULT_INJECTION=true`, broker có API điều khiển lỗi trên đường gửi webhook:

```bash
curl -X PUT localhost:8080/admin/fault -H 'Content-Type: application/json' \
  -d '{"drop_rate":0.4,"delay_ms":200,"duplicate_rate":0.3,"agent":"agent_B"}'
curl localhost:8080/admin/fault             # xem cấu hình và thống kê
curl -X DELETE localhost:8080/admin/fault   # tắt toàn bộ lỗi
```

| Trường           | Ý nghĩa |
|------------------|---------|
| `drop_rate`      | Xác suất (0–1) làm **mất** webhook: broker tưởng đã gửi, chỉ có thể retry nhờ thiếu ACK |
| `delay_ms`       | Làm **trễ** mỗi lần gửi; vượt 5000 ms thì lần gửi bị timeout và được retry |
| `duplicate_rate` | Xác suất gửi **trùng** webhook, để kiểm tra agent lọc trùng theo `message_id` |
| `agent`          | Chỉ gây lỗi cho tin gửi tới agent này (nên đặt khi broker dùng chung cả lớp) |

Phía agent, mock Agent B có `ACK_DROP_RATE` (giả lập mất ACK) và `ACK_DELAY` (ACK đến muộn).

Demo trọn kịch bản trên hệ thống đang chạy:

```bash
./scripts/fault-demo.sh
```

Script gửi 20 tin trong lúc bật lỗi rồi kiểm tra Agent B xử lý đủ 20 message với
deduplication trong bộ nhớ của mock Agent. Bản tự động của kịch bản này là test
`TestFaultInjectionEveryMessageDeliveredAndProcessedOnce`.

## Lưu ý cho các team Agent

- Agent không có IP public (chạy trên laptop) nhận tin bằng `GET /receive`; agent mẫu
  [`examples/python/agent.py`](examples/python/agent.py) có sẵn lệnh `poll`.
- Sau khi xử lý xong tin, **bắt buộc** gọi `POST /messages/{message_id}/ack`; nếu không,
  broker sẽ gửi lại tin.
- Broker đảm bảo giao **ít nhất một lần**, nên agent có thể nhận cùng một tin nhiều lần.
  Hãy lọc trùng theo `message_id` (xem `internal/mockagent`) và vẫn ACK lại tin trùng.

## Test

```bash
go test -race ./...
```
