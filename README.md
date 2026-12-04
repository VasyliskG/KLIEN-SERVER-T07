# Практична робота № 7 — Media Processing Service на gRPC

Внутрішній мікросервіс обробки та конвертації медіафайлів, з яким можна взаємодіяти **тільки через gRPC**.
Мережева взаємодія, серіалізація Protobuf, стрімінг і перехоплювачі працюють по-справжньому.
Сама обробка файлу імітується: стан завдання змінюється покроково за таймером.

Виконано всі три рівні:

| Рівень | Що реалізовано |
|---|---|
| 1. Базовий | Контракт `proto/media.proto` (proto3), кодогенерація через `protoc`, сервер на `:50051`, методи `SubmitJob` / `GetJobStatus`, сховище в пам'яті під `sync.RWMutex`, помилка `codes.NotFound` |
| 2. Середній | Метод `TrackProgress` (Server Streaming) з `ProgressUpdate`, стадії 25/50/75/100 %, статус `COMPLETED`, зупинка обробки за `stream.Context().Done()`, Go-клієнт (`grpc.NewClient`, `stream.Recv`, `io.EOF`) |
| 3. Поглиблений | Unary Interceptor: перевірка `x-api-key` у Metadata, лог з `peer.FromContext`, `info.FullMethod`, `time.Since`. Клієнт передає `metadata.NewOutgoingContext`, розбирає помилки через `status.FromError` / `status.Code`, показує негативний сценарій `Unauthenticated` |

Що додано понад завдання:
- **Stream Interceptor**: `TrackProgress` теж вимагає токен. Без нього потік був би незахищеним.
- **Валідація запиту**: обов'язкові `client_id` і `filename`, формат не може бути `UNSPECIFIED`, якість лише в межах 1..100. Інакше сервер повертає `codes.InvalidArgument`.
- Токен перевіряється порівнянням за сталий час (`crypto/subtle`).
- **Server Reflection**: grpcurl і Postman працюють без локального `.proto`.
- **Graceful shutdown** за Ctrl+C (`GracefulStop`).
- **Автотести** на `bufconn` з детектором гонок `-race`.

---

## Структура проєкту

```
.
├── proto/
│   ├── media.proto            # контракт (Single Source of Truth)
│   ├── media.pb.go            # згенеровано protoc-gen-go
│   └── media_grpc.pb.go       # згенеровано protoc-gen-go-grpc
├── internal/server/
│   ├── store.go               # JobStore: map + sync.RWMutex
│   ├── service.go             # MediaServer: SubmitJob, GetJobStatus, TrackProgress
│   ├── interceptor.go         # Unary/Stream interceptors: auth + логування
│   └── server_test.go         # інтеграційні тести через bufconn
├── cmd/
│   ├── server/main.go         # точка входу сервера (:50051)
│   └── client/main.go         # консольний CLI-клієнт
├── docs/screenshots/          # скриншоти для звіту
├── Makefile
└── go.mod                     # module media-service
```

## Контракт (`proto/media.proto`)

```protobuf
enum MediaFormat { MEDIA_FORMAT_UNSPECIFIED = 0; PNG = 1; JPEG = 2; WEBP = 3; MP4 = 4; }

message ProcessMediaRequest { string client_id = 1; string filename = 2; MediaFormat target_format = 3; int32 quality_level = 4; }
message JobResponse         { string job_id = 1; string status = 2; int64 created_at = 3; }
message GetJobStatusRequest { string job_id = 1; }
message JobStatusResponse   { string job_id = 1; string status = 2; int32 progress_percent = 3; int64 completed_at = 4; }
message ProgressUpdate      { string job_id = 1; string current_stage = 2; int32 progress_percent = 3; bool is_completed = 4; }

service MediaService {
  rpc SubmitJob(ProcessMediaRequest)     returns (JobResponse);
  rpc GetJobStatus(GetJobStatusRequest)  returns (JobStatusResponse);
  rpc TrackProgress(GetJobStatusRequest) returns (stream ProgressUpdate);
}
```

(Тут скорочено. Повні імена значень enum дивіться у файлі.)

### Життєвий цикл завдання

```
SubmitJob ──► QUEUED ──TrackProgress──► PROCESSING ──(100%)──► COMPLETED
                                            │
                              клієнт розірвав потік
                                            ▼
                                        CANCELED ──TrackProgress──► PROCESSING (перезапуск)
```

- Стадії для `MP4`: *Demuxing input stream* → *Encoding video frames* → *Remuxing audio and headers* → *Process completed successfully*.
- Стадії для зображень: *Reading file headers* → *Decoding and resampling pixels* → *Optimizing output size* → *Process completed successfully*.
- Якщо викликати `TrackProgress` для вже завершеного завдання, сервер одразу надішле одне фінальне оновлення (100 %).
- Якщо завдання вже обробляє інший потік, сервер поверне `FailedPrecondition`.

### Коди помилок

| Ситуація | gRPC-код |
|---|---|
| Немає `x-api-key` або ключ неправильний | `Unauthenticated` |
| Порожній `client_id`/`filename`/`job_id`, формат `UNSPECIFIED`, якість поза 1..100 | `InvalidArgument` |
| Завдання з таким `job_id` не існує | `NotFound` |
| Завдання вже обробляє інший потік | `FailedPrecondition` |
| Клієнт розірвав потік | `Canceled` |

---

## Встановлення інструментів

Потрібні Go ≥ 1.22 та `protoc`. Плагіни і grpcurl встановлюються так:

```bash
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
go install github.com/fullstorydev/grpcurl/cmd/grpcurl@latest
export PATH="$PATH:$(go env GOPATH)/bin"
```

Перевірено на таких версіях: Go 1.27.4, libprotoc 36.2, protoc-gen-go-grpc 1.6.2, grpc-go 1.85.0.

## Запуск

```bash
# 1. (опційно) перегенерувати код з контракту
make proto        # = protoc --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative proto/media.proto

# 2. сервер (термінал 1)
go run ./cmd/server
#   прапорці: -addr :50051  -api-key secret-media-token  -step 600ms
#   або змінні оточення MEDIA_ADDR, MEDIA_API_KEY

# 3. клієнт (термінал 2)
go run ./cmd/client
#   прапорці: -addr localhost:50051 -api-key ... -file input_video.mov -format MEDIA_FORMAT_MP4 -quality 85

# 4. тести
make test         # = go test -race ./...
```

### Перевірка через grpcurl

```bash
grpcurl -plaintext localhost:50051 list
grpcurl -plaintext localhost:50051 describe media.MediaService

# без токена → Unauthenticated
grpcurl -plaintext -d '{"client_id":"c","filename":"a.png","target_format":"MEDIA_FORMAT_WEBP","quality_level":70}' \
  localhost:50051 media.MediaService/SubmitJob

# з токеном
grpcurl -plaintext -H 'x-api-key: secret-media-token' \
  -d '{"client_id":"grpcurl","filename":"photo.png","target_format":"MEDIA_FORMAT_WEBP","quality_level":70}' \
  localhost:50051 media.MediaService/SubmitJob

grpcurl -plaintext -H 'x-api-key: secret-media-token' -d '{"job_id":"<UUID>"}' localhost:50051 media.MediaService/GetJobStatus
grpcurl -plaintext -H 'x-api-key: secret-media-token' -d '{"job_id":"<UUID>"}' localhost:50051 media.MediaService/TrackProgress
```

У **Postman** зробіть так: New → gRPC → `localhost:50051` → *Use server reflection*. Потім на вкладці Metadata додайте `x-api-key: secret-media-token`.

---

## Результати запуску

### Вивід клієнта (`go run ./cmd/client`)

```text
=== Media Processing Service CLI Client ===

[Step 1] Attempting RPC call WITHOUT authentication metadata...
[ERROR] Server responded with gRPC error: rpc error: code = Unauthenticated desc = Invalid or missing API key
[INFO] Access denied as expected. Authentication enforcement verified successfully.

[Step 1b] Attempting RPC call with WRONG API key...
[ERROR] Server responded with gRPC error: rpc error: code = Unauthenticated desc = Invalid or missing API key
[INFO] Access denied as expected. Authentication enforcement verified successfully.

[Step 2] Sending SubmitJob request with valid metadata (x-api-key: secret-media-token)...
[SUCCESS] Job created successfully:
  - Job ID:        430c1fa0-48e2-4bd5-b2b4-4cf732e96669
  - Initial State: QUEUED
  - Submitted At:  2026-12-04 10:27:07

[Step 3] Subscribing to Server Streaming: TrackProgress...
  [25%] Demuxing input stream...
  [50%] Encoding video frames...
  [75%] Remuxing audio and headers...
  [100%] Process completed successfully!

[Step 4] Checking final job status via GetJobStatus RPC...
  - Current Status: COMPLETED
  - Progress:       100%
  - Completed At:   2026-12-04 10:27:09

[Step 5] Requesting status of a non-existent job...
[INFO] Expected NotFound received: job "00000000-0000-0000-0000-000000000000" not found

=== Processing pipeline finished successfully ===
```

### Лог сервера

```text
2026/12/04 10:26:28 [SERVER] Starting Media Processing gRPC service on :50051...
2026/12/04 10:26:29 [INTERCEPTOR] Unary call Method=/media.MediaService/SubmitJob Client=127.0.0.1:60386 Auth=REJECTED Status=Unauthenticated Duration=2.016µs
2026/12/04 10:26:29 [INTERCEPTOR] Unary call Method=/media.MediaService/SubmitJob Client=127.0.0.1:60386 Auth=REJECTED Status=Unauthenticated Duration=1.551µs
2026/12/04 10:26:29 [STORAGE] Job registered: ID=789b9ee8-4985-4432-969a-8f4c00cbd9f2 Filename=input_video.mov TargetFormat=MEDIA_FORMAT_MP4 Status=QUEUED
2026/12/04 10:26:29 [INTERCEPTOR] Unary call Method=/media.MediaService/SubmitJob Client=127.0.0.1:60386 Auth=SUCCESS Status=OK Duration=48.363µs
2026/12/04 10:26:29 [STREAM] Client connected to track progress for JobID=789b9ee8-4985-4432-969a-8f4c00cbd9f2
2026/12/04 10:26:30 [STREAM] JobID=789b9ee8-... -> Sent stage "Demuxing input stream" (25%)
2026/12/04 10:26:30 [STREAM] JobID=789b9ee8-... -> Sent stage "Encoding video frames" (50%)
2026/12/04 10:26:31 [STREAM] JobID=789b9ee8-... -> Sent stage "Remuxing audio and headers" (75%)
2026/12/04 10:26:31 [STREAM] JobID=789b9ee8-... -> Sent stage "Process completed successfully" (100%)
2026/12/04 10:26:31 [STREAM] Progress tracking finished for JobID=789b9ee8-4985-4432-969a-8f4c00cbd9f2
2026/12/04 10:26:31 [INTERCEPTOR] Stream call Method=/media.MediaService/TrackProgress Client=127.0.0.1:60386 Auth=SUCCESS Status=OK Duration=2.408779908s
2026/12/04 10:26:31 [INTERCEPTOR] Unary call Method=/media.MediaService/GetJobStatus Client=127.0.0.1:60386 Auth=SUCCESS Status=OK Duration=6.395µs
2026/12/04 10:26:31 [INTERCEPTOR] Unary call Method=/media.MediaService/GetJobStatus Client=127.0.0.1:60386 Auth=SUCCESS Status=NotFound Duration=8.102µs
```

### Скасування потоку клієнтом

Тут grpcurl перервали через ~1 с після підписки на `TrackProgress`:

```text
[STREAM] JobID=d1d98dd7-... -> Sent stage "Demuxing input stream" (25%)
[STREAM] Client disconnected, processing aborted for JobID=d1d98dd7-... (context canceled)
[INTERCEPTOR] Stream call Method=/media.MediaService/TrackProgress ... Auth=SUCCESS Status=Canceled Duration=994.196373ms
```

```json
{ "jobId": "d1d98dd7-5a71-4db0-a250-b43b0c3c4596", "status": "CANCELED", "progressPercent": 25 }
```

### Тести (`go test -race -v ./...`)

```text
--- PASS: TestAuthRejectsMissingAndWrongKey
--- PASS: TestSubmitJobValidation   (6 підтестів)
--- PASS: TestGetJobStatusNotFound
--- PASS: TestFullPipeline
--- PASS: TestTrackProgressCancellationStopsProcessing
--- PASS: TestTrackProgressNotFound
ok  	media-service/internal/server
```

---

## Скриншоти

Скриншоти лежать у `docs/screenshots/`:

| Файл | Що показує |
|---|---|
| `01-protoc-codegen.png` | `make proto` і згенеровані `media.pb.go` / `media_grpc.pb.go` |
| `02-server-start.png` | Сервер запущено на `:50051` |
| `03-client-run.png` | Повний вивід CLI-клієнта (кроки 1–5, без помилок) |
| `04-server-logs.png` | Логи сервера: `[INTERCEPTOR]`, `[STORAGE]`, `[STREAM]` |
| `05-grpcurl-unauth.png` | grpcurl без токена → `Unauthenticated` |
| `06-grpcurl-stream.png` | grpcurl `TrackProgress` — потік оновлень 25 → 100 % |
| `07-grpcurl-notfound.png` | `GetJobStatus` з неіснуючим ID → `NotFound` |
| `08-stream-cancel.png` | Розрив потоку → `Canceled`, завдання у стані `CANCELED` |
| `09-tests.png` | `go test -race -v ./...` — усі тести PASS |

<!-- Вставка в звіт: ![Клієнт](docs/screenshots/03-client-run.png) -->

---

## Відповіді на контрольні питання

**1. Чим архітектура gRPC відрізняється від REST over HTTP/1.1?**
REST побудований навколо ресурсів (URL + HTTP-дієслова) і зазвичай передає текстовий JSON. Схема даних у ньому необов'язкова (OpenAPI додають окремо).
gRPC працює інакше: клієнт викликає віддалені *процедури* за строгим `.proto`-контрактом. Дані йдуть у бінарному Protobuf через HTTP/2. Тому:
- повідомлення компактніші, а маршалінг швидший;
- клієнт і сервер генеруються з одного контракту, тож типи перевіряє компілятор;
- HTTP/2 мультиплексує багато викликів через одне TCP-з'єднання;
- підтримуються потоки в обидва боки, deadline-и і власні статус-коди.
Мінус: браузер не може викликати gRPC напряму (потрібен gRPC-Web), а бінарний трафік важче читати людині.

**2. Навіщо номери полів і чому їх не можна змінювати?**
У бінарному форматі поле позначається не іменем, а *тегом*. Тег = номер поля + тип кодування (wire type). Імена у передані байти взагалі не потрапляють.
Якщо змінити номер або використати його для поля іншого типу, старі клієнти й сервери розшифрують байти як не те поле. Дані тихо зіпсуються або декодування впаде.
Тому номер можна лише залишити або видалити. Видалений номер позначають `reserved`, щоб його ніхто не використав повторно. Номери 1–15 займають один байт, тож їх варто віддавати полям, які трапляються найчастіше.

**3. Чим скалярні типи відрізняються від `enum`? Чому перше значення enum має бути 0?**
Скалярні типи (`int32`, `string`, `bool`, `bytes`, …) зберігають довільне значення свого типу. `enum` — це іменований набір цілочисельних констант, який на дроті кодується як `varint`.
У proto3 немає ознаки «поле задано». Відсутнє поле декодується як значення за замовчуванням, а для enum це 0. Тому 0 має бути першим і означати «не вказано» (`MEDIA_FORMAT_UNSPECIFIED`). Так сервер відрізнить «клієнт не передав формат» від реального вибору. Через це сервер і відхиляє `UNSPECIFIED`.
Друга причина — сумісність: невідоме значення enum, яке надіслав новіший клієнт, не ламає старий сервер.

**4. Чотири типи RPC. Коли потрібен Server Streaming?**
- *Unary*: один запит → одна відповідь.
- *Server streaming*: один запит → потік відповідей.
- *Client streaming*: потік запитів → одна відповідь.
- *Bidirectional streaming*: два незалежні потоки.

Server Streaming підходить, коли сервер має повідомляти про хід тривалої операції (як `TrackProgress` у цій роботі). Ще приклади: підписка на події чи котирування, віддача великої вибірки частинами, хвіст логів.

**5. Як gRPC-сервер повертає помилки і чому не рядком у тілі?**
Обробник повертає `error`, створений через `status.Error(codes.X, msg)`. Код і повідомлення йдуть у трейлерах `grpc-status` і `grpc-message`. Для детальніших даних є `grpc-status-details-bin` (`google.rpc.Status`).
Якщо повертати помилку рядком у тілі, з'являються проблеми:
- клієнт мусить парсити текст замість того, щоб перевірити `status.Code(err)`;
- ламаються ретраї, балансувальники, інтерцептори і метрики, які орієнтуються на стандартні коди;
- змішуються «успішна» відповідь і помилка;
- зникає контракт, однаковий для всіх мов.

**6. Що таке gRPC Metadata і як вони передаються?**
Metadata — це пари ключ-значення про сам виклик, а не про бізнес-дані: токени, trace-id, мова тощо.
Вхідні метадані йдуть як HTTP/2 **HEADERS** на початку запиту. Вихідні — як заголовки відповіді (`grpc.SetHeader`) і як **трейлери** в кінці (`grpc.SetTrailer`, `grpc-status`).
Ключі пишуться малими літерами. Ключі з суфіксом `-bin` містять бінарні значення в base64. Префікс `grpc-` зарезервований.
Службові псевдозаголовки: `:path` = `/media.MediaService/SubmitJob`, `content-type: application/grpc`, `te: trailers`, `grpc-timeout`.
У цій роботі використано `x-api-key`. Клієнт задає його через `metadata.NewOutgoingContext`, сервер читає через `metadata.FromIncomingContext`.

**7. Як працюють Unary Interceptors у Go?**
Interceptor — це функція `func(ctx, req, info, handler) (resp, error)`. Сервер викликає її замість обробника. Вона може:
- щось зробити *до* виклику (перевірити токен, засікти час, прочитати peer);
- викликати `handler(ctx, req)` або не викликати і одразу повернути помилку;
- щось зробити *після* виклику (порахувати тривалість, записати статус-код у лог чи метрики).

Підключається через `grpc.UnaryInterceptor(...)`. Кілька інтерцепторів об'єднують через `grpc.ChainUnaryInterceptor`. Для потоків є окремий `StreamServerInterceptor`.
Так наскрізна логіка (auth, логування, метрики, трасування, recovery від panic) живе в одному місці, а бізнес-методи її не дублюють. Тут `Auth.UnaryInterceptor` відхиляє запит без ключа ще до обробника і пише рядок `[INTERCEPTOR] ... Duration=...`.

**8. Навіщо стежити за `stream.Context().Done()`?**
Контекст потоку скасовується, коли клієнт відключився, спрацював deadline або сервер зупиняється. Якщо обробник цього не помічає, він далі «обробляє» і робить `Send` у мертвий потік. Через це:
- витікають горутини і ресурси (CPU, пам'ять, файли);
- `GracefulStop` довше чекає завершення;
- залишається неконсистентний стан.

У `TrackProgress` очікування кожної стадії зроблено через `select` з `<-ctx.Done()`. При скасуванні обробка зупиняється одразу, завдання отримує статус `CANCELED`, а метод повертає `codes.Canceled`. Це перевіряє тест `TestTrackProgressCancellationStopsProcessing`.
