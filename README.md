# Croc Adaptive FPS Video Streaming (Windows PiP)

Phiên bản mở rộng của [`schollz/croc`](https://github.com/schollz/croc) (v11) trên Windows, bổ sung tính năng **truyền phát video trực tiếp thích nghi theo băng thông (Adaptive FPS Video Streaming)** với khả năng **gộp màn hình + webcam dạng Picture-in-Picture (PiP)** bằng FFmpeg đi qua kênh TCP đã mã hóa đầu-cuối (PAKE + AES-256-GCM) của `croc`.

---

## Tính năng nổi bật

- **3 chế độ quay trực tiếp qua FFmpeg trên Windows:**
  - `pip` *(mặc định)*: Gộp màn hình (`gdigrab`, scale `1280:-1`) + webcam (`dshow`, scale `320:-1`) ở góc dưới bên phải bằng `-filter_complex`.
  - `screen`: Chỉ quay màn hình desktop (`gdigrab`).
  - `cam`: Chỉ quay webcam (`dshow`).
- **Mã hóa đầu-cuối (E2EE):** Tận dụng quy trình kết nối Relay/Local và trao đổi khóa PAKE (+ SAS nếu bật `--confirm`) sẵn có của `croc`. Mỗi khung hình được mã hóa bằng **AES-256-GCM**.
- **Giao thức đóng gói (Framing) 12 byte BigEndian:**
  - `4 byte uint32`: Độ dài payload JPEG.
  - `8 byte int64`: Thời điểm gửi (`UnixMilli`) để theo dõi độ trễ.
  - `N byte`: Dữ liệu ảnh JPEG hoàn chỉnh.
- **Chống trễ (Anti-Bufferbloat) & tối ưu độ trễ thấp:**
  - Kênh đệm kích thước 1 (`latestFrame := make(chan []byte, 1)`) tự động bỏ frame cũ khi mạng chậm để luôn ưu tiên frame mới nhất.
  - Đồng bộ mốc thời gian (`-use_wallclock_as_timestamps 1`, `setpts=PTS-STARTPTS`, `overlay=...:repeatlast=1`), tắt buffer FFmpeg (`-fflags nobuffer`, `-flush_packets 1`), bật `TCP_NODELAY` và giới hạn bộ đệm socket TCP `128 KiB` ở cả hai đầu.
- **Điều khiển tốc độ khung hình thích nghi (EMA + AIMD):**
  - Đo thời gian ghi (`elapsed`) mỗi frame và làm mượt băng thông bằng EMA (`alpha = 0.25`).
  - **Multiplicative Decrease:** Khi `elapsed > 1/targetFPS`, giảm nhanh `targetFPS` (`× 0.75`, tối thiểu `--min-fps`).
  - **Additive Increase:** Khi mạng ổn định liên tục 2 giây, tăng dần `+2 FPS` (tối đa `--max-fps`).
- **Xem trực tiếp trên trình duyệt:** Máy nhận tự mở HTTP server nhẹ tại `http://localhost:<view-port>/stream` (`multipart/x-mixed-replace; boundary=frame`) và trang xem nhanh tại `http://localhost:<view-port>/`, hỗ trợ nhiều tab trình duyệt cùng lúc.
- **Thoát sạch trên Windows:** Bắt tín hiệu `Ctrl+C` (`os.Interrupt` / `SIGTERM`), gửi lệnh `q` cho FFmpeg giải phóng webcam và đảm bảo kết thúc tiến trình con `ffmpeg.exe`, không để lại tiến trình chạy ngầm.
- **Tương thích hoàn toàn:** Giữ nguyên 100% tính năng gửi/nhận file, thư mục, văn bản gốc của `croc` khi không truyền cờ `--stream`.

---

## Kiến trúc luồng xử lý

```text
[MÁY GỬI - Sender]
  FFmpeg (gdigrab + dshow -> filter_complex PiP -> MJPEG stdout)
       │
       ▼  Goroutine 1: Capture & Parse (tách JPEG theo 0xFF 0xD8 .. 0xFF 0xD9)
  latestFrame (chan []byte, cap=1)  ──► Channel đầy: vứt frame cũ, tăng Dropped
       │
       ▼  Goroutine 2: Adaptive Sender (pacing theo targetFPS, EMA + AIMD)
  [Header 12B BigEndian (Len + UnixMilli) + JPEG] ──► AES-256-GCM ──► croc TCP (128 KiB buf)
                                                                            │
                                                      (LAN --local hoặc Relay)
                                                                            ▼
[MÁY NHẬN - Receiver]
  croc TCP (128 KiB buf) ──► AES-256-GCM Decrypt ──► Parse Header 12B (tính Latency)
       │
       ▼
  mjpegBroker (fan-out latest frame cho các viewer)
       │
       ▼
  HTTP Server: http://localhost:<view-port>/stream  (multipart/x-mixed-replace)
       │
       ▼
  Trình duyệt (Chrome / Edge / Firefox)
```

---

## Cấu trúc mã nguồn đã chỉnh sửa / bổ sung

| Tệp | Mô tả |
| :--- | :--- |
| `src/cli/cli.go` | Khai báo các cờ CLI `--stream`, `--stream-mode`, `--webcam`, `--max-fps`, `--min-fps`, `--view-port` và truyền vào `croc.Options`. |
| `src/croc/stream.go` | Triển khai framing 12 byte, lệnh FFmpeg low-latency cho 3 chế độ, parser MJPEG, bộ điều khiển EMA + AIMD, `sendAdaptiveStream()`, `receiveAdaptiveStream()` và `mjpegBroker`. |
| `src/croc/stream_test.go` | Bộ 7 unit test cho validation, tham số FFmpeg, framing 12 byte, tách JPEG qua chunk boundary, drop-oldest, thuật toán AIMD và HTTP MJPEG end-to-end. |
| `src/croc/croc.go` | Bổ sung các trường streaming vào `Options`, rẽ nhánh sang `sendAdaptiveStream()` / `receiveAdaptiveStream()` ngay sau khi hoàn tất kết nối Relay/Local và trao đổi khóa PAKE. |
| `src/croc/tailcat_negotiation.go` | Bỏ qua Tailcat và kích hoạt trực tiếp kênh bảo mật khi chạy ở chế độ `--stream`. |
| `src/croc/ctx.go` | Không ghi gói lỗi JSON lên luồng nhị phân video khi ngắt kết nối streaming. |

---

## Yêu cầu môi trường

- **Hệ điều hành:** Windows 10 / 11 (x64)
- **Go:** phiên bản `1.27+` (để build từ mã nguồn)
- **FFmpeg:** đã cài đặt và có trong biến môi trường `PATH` trên **máy gửi** (máy nhận không cần FFmpeg).
  - Cài nhanh bằng `winget`:
    ```powershell
    winget install Gyan.FFmpeg
    ```
  - Sau khi cài, mở lại PowerShell (hoặc nạp lại `PATH`) và kiểm tra:
    ```powershell
    ffmpeg -version
    ```

---

## Hướng dẫn Build

Tại thư mục gốc dự án (`d:\streaming`):

```powershell
go build -o croc.exe .
```

Copy tệp `croc.exe` sang máy nhận nếu thử nghiệm trên 2 máy khác nhau.

---

## Danh sách cờ dòng lệnh (CLI Flags)

| Cờ | Kiểu | Mặc định | Áp dụng | Mô tả |
| :--- | :--- | :--- | :--- | :--- |
| `--stream` | `bool` | `false` | Gửi & Nhận | Bật chế độ phát/nhận video trực tiếp thay vì gửi file tĩnh. |
| `--stream-mode` | `string` | `"pip"` | Máy gửi | Chế độ quay: `pip`, `screen`, hoặc `cam`. |
| `--webcam` | `string` | `""` | Máy gửi | Tên thiết bị webcam DirectShow trên Windows (bắt buộc với `pip` và `cam`). |
| `--max-fps` | `int` | `30` | Máy gửi | Giới hạn FPS tối đa cho thuật toán Adaptive FPS. |
| `--min-fps` | `int` | `2` | Máy gửi | Giới hạn FPS tối thiểu khi mạng nghẽn. |
| `--view-port` | `int` | `8080` | Máy nhận | Cổng HTTP localhost để xem stream trên trình duyệt. |

---

## Hướng dẫn chạy thử nghiệm trên 2 máy

### Bước 1: Tìm tên thiết bị webcam trên máy gửi
```powershell
ffmpeg -list_devices true -f dshow -i dummy
```
Tìm dòng có nhãn `(video)`, ví dụ: `"Integrated Camera" (video)`.

### Bước 2: Chạy trên Máy Gửi (Sender)

Chọn **1 trong 3 chế độ** dưới đây *(khuyên thêm `--local` nếu 2 máy cùng mạng LAN/Wi-Fi để đạt độ trễ thấp nhất ~80–180 ms)*:

- **Chế độ Picture-in-Picture (`pip`):**
  ```powershell
  .\croc.exe --local send --stream --code test-stream-123 --stream-mode pip --webcam "Integrated Camera" --max-fps 25 --min-fps 2
  ```
- **Chỉ quay màn hình (`screen`):**
  ```powershell
  .\croc.exe --local send --stream --code test-stream-123 --stream-mode screen --max-fps 25 --min-fps 2
  ```
- **Chỉ quay webcam (`cam`):**
  ```powershell
  .\croc.exe --local send --stream --code test-stream-123 --stream-mode cam --webcam "Integrated Camera" --max-fps 25 --min-fps 2
  ```

*(Nếu truyền qua Internet giữa 2 máy khác mạng, bỏ cờ `--local` để dùng Relay tự động.)*

### Bước 3: Chạy trên Máy Nhận (Receiver)
```powershell
.\croc.exe --local --stream --view-port 8080 test-stream-123
```

Khi kết nối thành công, mở trình duyệt trên máy nhận và truy cập:
- Trang xem đầy đủ: `http://localhost:8080/`
- Luồng MJPEG trực tiếp: `http://localhost:8080/stream`

Nhấn `Ctrl+C` ở bất kỳ máy nào để dừng phiên truyền phát và tắt sạch `ffmpeg.exe`.

---

## Đọc hiểu thông số Log & Kiểm thử nghẽn mạng

### Log máy gửi (mỗi 1 giây)
```text
[STREAM] Throughput: 366.52 MB/s | Target FPS: 25 | Sent: 2014 | Dropped: 44
```
- **`Throughput`**: Băng thông ghi tức thời vào socket TCP (`kích thước frame / elapsed`), được làm mượt bằng EMA.
- **`Target FPS`**: FPS mục tiêu hiện tại do thuật toán AIMD điều khiển.
- **`Sent`**: Tổng số frame tích lũy đã gửi từ đầu phiên (hiệu 2 dòng liên tiếp là số frame gửi thực tế trong giây đó).
- **`Dropped`**: Tổng số frame cũ đã bị bỏ qua để chống trễ bufferbloat.

### Log máy nhận (mỗi 1 giây)
```text
[STREAM] Receiving | FPS: 23 | Latency: 12 ms | Frames: 2014 | Viewers: 1
```
- **`FPS`**: Số frame thực tế nhận được trong giây vừa qua.
- **`Latency`**: Chênh lệch `UnixMilli(nhận) - UnixMilli(gửi)` *(lưu ý: giữa 2 máy khác nhau cần đồng bộ giờ hệ thống NTP để chỉ số này không bị lệch đồng hồ)*.
- **`Viewers`**: Số tab trình duyệt đang kết nối vào `/stream`.

### Giả lập mạng nghẽn để kiểm chứng AIMD
- Dùng [**clumsy**](https://jagt.github.io/clumsy/) (chạy quyền Administrator) với bộ lọc `tcp and (ip.DstAddr == <IP_MAY_NHAN> or ip.SrcAddr == <IP_MAY_NHAN>)`, bật **Lag** (`150–300 ms`) hoặc **Drop** (`5–15%`) trong lúc stream đang chạy để quan sát `Target FPS` tự giảm và tự tăng lại `+2 FPS` mỗi 2 giây khi tắt nghẽn.
- Hoặc dùng **NetLimiter** giới hạn tốc độ upload của `croc.exe` xuống `200–400 KB/s`.

---

## Chạy Unit Test

```powershell
go test -v ./src/croc -run "TestValidateStreamOptions|TestBuildFFmpegArgs|TestEncodeDecodeStreamFrame|TestExtractJPEGFramesAcrossChunks|TestPushLatestFrameDropsOldest|TestAdaptiveFPSControllerAIMD|TestReceiveAdaptiveStreamServesMJPEGOverEncryptedComm"
```

---

## Ghi nhận nguồn gốc

Dự án được xây dựng dựa trên mã nguồn mở [`schollz/croc`](https://github.com/schollz/croc) (giấy phép MIT).
