package croc

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/schollz/croc/v11/src/crypt"
	log "github.com/schollz/croc/v11/src/logger"
)

const (
	defaultStreamMode    = "pip"
	defaultStreamMaxFPS  = 30
	defaultStreamMinFPS  = 2
	defaultStreamPort    = 8080
	streamFrameHeaderLen = 12
	maxStreamFrameBytes  = 16 * 1024 * 1024
	streamEMAAlpha       = 0.25
	streamStableWindow   = 2 * time.Second
	streamAIMDAddStep    = 2
)

var (
	jpegSOI = []byte{0xFF, 0xD8}
	jpegEOI = []byte{0xFF, 0xD9}
)

// ValidateStreamSendOptions normalizes and validates sender-side streaming options.
func ValidateStreamSendOptions(opts *Options) error {
	if opts == nil {
		return errors.New("stream options are required")
	}
	mode := strings.ToLower(strings.TrimSpace(opts.StreamMode))
	if mode == "" {
		mode = defaultStreamMode
	}
	switch mode {
	case "screen", "cam", "pip":
	default:
		return fmt.Errorf("invalid --stream-mode %q (choose screen, cam, or pip)", opts.StreamMode)
	}
	opts.StreamMode = mode

	if opts.MaxFPS == 0 {
		opts.MaxFPS = defaultStreamMaxFPS
	}
	if opts.MinFPS == 0 {
		opts.MinFPS = defaultStreamMinFPS
	}
	if opts.MinFPS < 1 {
		return fmt.Errorf("--min-fps must be at least 1 (got %d)", opts.MinFPS)
	}
	if opts.MaxFPS < opts.MinFPS {
		return fmt.Errorf("--max-fps (%d) must be greater than or equal to --min-fps (%d)", opts.MaxFPS, opts.MinFPS)
	}

	opts.Webcam = strings.TrimSpace(opts.Webcam)
	if (mode == "cam" || mode == "pip") && opts.Webcam == "" {
		return fmt.Errorf("--webcam is required for --stream-mode %s (find your device name with: ffmpeg -list_devices true -f dshow -i dummy)", mode)
	}
	return nil
}

// ValidateStreamReceiveOptions normalizes and validates receiver-side streaming options.
func ValidateStreamReceiveOptions(opts *Options) error {
	if opts == nil {
		return errors.New("stream options are required")
	}
	if opts.ViewPort == 0 {
		opts.ViewPort = defaultStreamPort
	}
	if opts.ViewPort < 1 || opts.ViewPort > 65535 {
		return fmt.Errorf("--view-port must be between 1 and 65535 (got %d)", opts.ViewPort)
	}
	return nil
}

// buildFFmpegArgs builds a low-latency FFmpeg argument list for Windows
// screen/webcam/PiP capture with synchronized timestamps and immediate flushing.
func buildFFmpegArgs(mode, webcam string, maxFPS int) ([]string, error) {
	fps := strconv.Itoa(maxFPS)
	switch mode {
	case "screen":
		return []string{
			"-fflags", "nobuffer",
			"-analyzeduration", "0",
			"-probesize", "32768",
			"-f", "gdigrab",
			"-framerate", fps,
			"-i", "desktop",
			"-vf", "scale=1280:-1:flags=fast_bilinear",
			"-fps_mode", "passthrough",
			"-f", "image2pipe",
			"-vcodec", "mjpeg",
			"-q:v", "7",
			"-flush_packets", "1",
			"-",
		}, nil
	case "cam":
		if strings.TrimSpace(webcam) == "" {
			return nil, errors.New("webcam device name is required for cam mode")
		}
		return []string{
			"-fflags", "nobuffer",
			"-analyzeduration", "0",
			"-probesize", "32768",
			"-rtbufsize", "32M",
			"-f", "dshow",
			"-i", fmt.Sprintf("video=%s", webcam),
			"-vf", "scale=1280:-1:flags=fast_bilinear",
			"-fps_mode", "passthrough",
			"-f", "image2pipe",
			"-vcodec", "mjpeg",
			"-q:v", "7",
			"-flush_packets", "1",
			"-",
		}, nil
	case "pip":
		if strings.TrimSpace(webcam) == "" {
			return nil, errors.New("webcam device name is required for pip mode")
		}
		return []string{
			"-fflags", "nobuffer",
			"-analyzeduration", "0",
			"-probesize", "32768",
			"-use_wallclock_as_timestamps", "1",
			"-f", "gdigrab",
			"-framerate", fps,
			"-i", "desktop",
			"-fflags", "nobuffer",
			"-analyzeduration", "0",
			"-probesize", "32768",
			"-use_wallclock_as_timestamps", "1",
			"-rtbufsize", "32M",
			"-f", "dshow",
			"-i", fmt.Sprintf("video=%s", webcam),
			"-filter_complex", "[0:v]setpts=PTS-STARTPTS,scale=1280:-1:flags=fast_bilinear[bg];[1:v]setpts=PTS-STARTPTS,scale=320:-1:flags=fast_bilinear[cam];[bg][cam]overlay=W-w-20:H-h-20:shortest=0:repeatlast=1:eof_action=repeat",
			"-fps_mode", "passthrough",
			"-f", "image2pipe",
			"-vcodec", "mjpeg",
			"-q:v", "7",
			"-flush_packets", "1",
			"-",
		}, nil
	default:
		return nil, fmt.Errorf("unsupported stream mode %q", mode)
	}
}

// encodeStreamFrame packs a 12-byte BigEndian header (uint32 payload length +
// int64 UnixMilli timestamp) followed by the raw JPEG payload into dst.
func encodeStreamFrame(dst, jpeg []byte, timestampMs int64) []byte {
	totalLen := streamFrameHeaderLen + len(jpeg)
	if cap(dst) < totalLen {
		dst = make([]byte, totalLen)
	} else {
		dst = dst[:totalLen]
	}
	binary.BigEndian.PutUint32(dst[0:4], uint32(len(jpeg)))
	binary.BigEndian.PutUint64(dst[4:12], uint64(timestampMs))
	copy(dst[streamFrameHeaderLen:], jpeg)
	return dst
}

// decodeStreamFrame unpacks the 12-byte BigEndian header and returns the JPEG payload slice.
func decodeStreamFrame(packet []byte) (jpeg []byte, timestampMs int64, err error) {
	if len(packet) < streamFrameHeaderLen {
		return nil, 0, fmt.Errorf("stream frame too short: %d bytes", len(packet))
	}
	payloadLen := binary.BigEndian.Uint32(packet[0:4])
	timestampMs = int64(binary.BigEndian.Uint64(packet[4:12]))
	if payloadLen == 0 || payloadLen > maxStreamFrameBytes {
		return nil, 0, fmt.Errorf("invalid stream frame payload length: %d", payloadLen)
	}
	if len(packet)-streamFrameHeaderLen != int(payloadLen) {
		return nil, 0, fmt.Errorf("stream frame length mismatch: header=%d actual=%d", payloadLen, len(packet)-streamFrameHeaderLen)
	}
	return packet[streamFrameHeaderLen:], timestampMs, nil
}

// extractJPEGFrames extracts all complete JPEG frames (0xFF 0xD8 ... 0xFF 0xD9)
// from buf, invoking emit for each copied frame, and returns the remaining tail.
func extractJPEGFrames(buf []byte, emit func(frame []byte)) []byte {
	for {
		soi := bytes.Index(buf, jpegSOI)
		if soi < 0 {
			// Keep the trailing byte if it is 0xFF so a split SOI marker across reads still matches.
			if len(buf) > 0 && buf[len(buf)-1] == 0xFF {
				buf[0] = 0xFF
				return buf[:1]
			}
			return buf[:0]
		}
		if soi > 0 {
			n := copy(buf, buf[soi:])
			buf = buf[:n]
		}
		if len(buf) < 4 {
			return buf
		}
		eoiRel := bytes.Index(buf[2:], jpegEOI)
		if eoiRel < 0 {
			if len(buf) > maxStreamFrameBytes {
				return buf[:0]
			}
			return buf
		}
		frameEnd := 2 + eoiRel + 2
		frame := make([]byte, frameEnd)
		copy(frame, buf[:frameEnd])
		emit(frame)

		remaining := copy(buf, buf[frameEnd:])
		buf = buf[:remaining]
	}
}

// pushLatestFrame delivers frame into a size-1 channel, dropping any unread
// older frame so the sender never accumulates latency (anti-bufferbloat).
func pushLatestFrame(ch chan []byte, frame []byte, dropped *atomic.Uint64) {
	select {
	case ch <- frame:
		return
	default:
	}

	// Channel was full: drop the stale frame and insert the newest one.
	select {
	case <-ch:
		if dropped != nil {
			dropped.Add(1)
		}
	default:
	}

	select {
	case ch <- frame:
	default:
		if dropped != nil {
			dropped.Add(1)
		}
	}
}

// adaptiveFPSController tracks EMA-smoothed throughput and adjusts targetFPS
// using AIMD (multiplicative decrease on congestion, +2 FPS additive increase
// after 2 consecutive stable seconds).
type adaptiveFPSController struct {
	mu          sync.Mutex
	minFPS      int
	maxFPS      int
	targetFPS   int
	emaBps      float64
	hasSample   bool
	stableSince time.Time
}

func newAdaptiveFPSController(minFPS, maxFPS int) *adaptiveFPSController {
	if minFPS < 1 {
		minFPS = defaultStreamMinFPS
	}
	if maxFPS < minFPS {
		maxFPS = minFPS
	}
	return &adaptiveFPSController{
		minFPS:    minFPS,
		maxFPS:    maxFPS,
		targetFPS: maxFPS,
	}
}

func (a *adaptiveFPSController) RecordSend(wireBytes int, elapsed time.Duration, now time.Time) int {
	a.mu.Lock()
	defer a.mu.Unlock()

	// Guard against sub-timer-resolution writes so throughput remains finite.
	effectiveElapsed := max(elapsed, 100*time.Microsecond)
	instantBps := float64(wireBytes) / effectiveElapsed.Seconds()
	if !a.hasSample {
		a.emaBps = instantBps
		a.hasSample = true
	} else {
		a.emaBps = streamEMAAlpha*instantBps + (1.0-streamEMAAlpha)*a.emaBps
	}

	frameBudget := time.Second / time.Duration(a.targetFPS)
	if elapsed > frameBudget {
		// Smooth Multiplicative Decrease on congestion (0.75x) to prevent sudden stutter.
		decreased := int(float64(a.targetFPS) * 0.75)
		if decreased >= a.targetFPS {
			decreased = a.targetFPS - 1
		}
		if decreased < a.minFPS {
			decreased = a.minFPS
		}
		a.targetFPS = decreased
		a.stableSince = time.Time{}
	} else {
		// Additive Increase after 2 consecutive stable seconds.
		if a.stableSince.IsZero() {
			a.stableSince = now
		} else if now.Sub(a.stableSince) >= streamStableWindow {
			if a.targetFPS < a.maxFPS {
				a.targetFPS += streamAIMDAddStep
				if a.targetFPS > a.maxFPS {
					a.targetFPS = a.maxFPS
				}
			}
			a.stableSince = now
		}
	}

	return a.targetFPS
}

func (a *adaptiveFPSController) Snapshot() (throughputMBs float64, targetFPS int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.emaBps / (1024 * 1024), a.targetFPS
}

// tailBuffer keeps the last N bytes written to it (used for capturing FFmpeg stderr).
type tailBuffer struct {
	mu  sync.Mutex
	max int
	buf []byte
}

func newTailBuffer(maxBytes int) *tailBuffer {
	return &tailBuffer{max: maxBytes}
}

func (t *tailBuffer) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.buf = append(t.buf, p...)
	if len(t.buf) > t.max {
		t.buf = append([]byte(nil), t.buf[len(t.buf)-t.max:]...)
	}
	return len(p), nil
}

func (t *tailBuffer) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return strings.TrimSpace(string(t.buf))
}

func (c *Client) sendAdaptiveStream() error {
	if err := ValidateStreamSendOptions(&c.Options); err != nil {
		return err
	}
	conn := c.connection(0)
	if conn == nil {
		return errors.New("stream connection is not established")
	}
	if c.dataAEAD == nil {
		if len(c.Key) == 0 {
			return errors.New("stream encryption key is not initialized")
		}
		aead, err := crypt.NewAESGCM(c.Key)
		if err != nil {
			return fmt.Errorf("initialize stream cipher: %w", err)
		}
		c.dataAEAD = aead
	}
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		return fmt.Errorf("ffmpeg was not found in PATH: %w", err)
	}

	args, err := buildFFmpegArgs(c.Options.StreamMode, c.Options.Webcam, c.Options.MaxFPS)
	if err != nil {
		return err
	}

	// Clear stale write deadlines, disable Nagle's algorithm, and cap SO_SNDBUF
	// to ~128 KiB so stale frames never pile up inside the OS TCP buffer.
	if rawConn := conn.Connection(); rawConn != nil {
		_ = rawConn.SetWriteDeadline(time.Time{})
		if tcpConn, ok := rawConn.(*net.TCPConn); ok {
			_ = tcpConn.SetNoDelay(true)
			_ = tcpConn.SetWriteBuffer(128 * 1024)
		}
	}

	sigCtx, stopSignals := signal.NotifyContext(c.clientContext(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	streamCtx, cancelStream := context.WithCancel(sigCtx)
	defer cancelStream()

	// Unblock any in-flight TCP write when the stream context is cancelled.
	stopCloseConn := context.AfterFunc(streamCtx, conn.Close)
	defer stopCloseConn()

	cmd := exec.Command("ffmpeg", args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return fmt.Errorf("open ffmpeg stdout pipe: %w", err)
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return fmt.Errorf("open ffmpeg stdin pipe: %w", err)
	}
	stderrTail := newTailBuffer(4096)
	cmd.Stderr = stderrTail

	log.Debugf("starting ffmpeg: ffmpeg %s", strings.Join(args, " "))
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start ffmpeg: %w", err)
	}

	cmdDone := make(chan error, 1)
	go func() {
		cmdDone <- cmd.Wait()
	}()

	var stopFFmpegOnce sync.Once
	stopFFmpeg := func() {
		stopFFmpegOnce.Do(func() {
			// Ask FFmpeg politely to quit so DirectShow devices release cleanly.
			if stdin != nil {
				_, _ = io.WriteString(stdin, "q\n")
				_ = stdin.Close()
			}
			timer := time.NewTimer(250 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-cmdDone:
				return
			case <-timer.C:
			}
			// Force-kill FFmpeg so no orphaned process remains on Windows.
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
			}
			<-cmdDone
		})
	}
	defer stopFFmpeg()

	go func() {
		<-streamCtx.Done()
		stopFFmpeg()
	}()

	fmt.Printf("[STREAM] Connected! Streaming mode=%s (FPS range: %d-%d). Press Ctrl+C to stop.\n",
		c.Options.StreamMode, c.Options.MinFPS, c.Options.MaxFPS)

	latestFrame := make(chan []byte, 1)
	var sentFrames atomic.Uint64
	var droppedFrames atomic.Uint64
	controller := newAdaptiveFPSController(c.Options.MinFPS, c.Options.MaxFPS)

	// Goroutine 1: Capture & Parse JPEG frames from FFmpeg stdout.
	captureErrCh := make(chan error, 1)
	go func() {
		defer close(latestFrame)
		readBuf := make([]byte, 64*1024)
		acc := make([]byte, 0, 512*1024)
		for {
			n, readErr := stdout.Read(readBuf)
			if n > 0 {
				acc = append(acc, readBuf[:n]...)
				acc = extractJPEGFrames(acc, func(frame []byte) {
					pushLatestFrame(latestFrame, frame, &droppedFrames)
				})
			}
			if readErr != nil {
				if errors.Is(readErr, io.EOF) || streamCtx.Err() != nil {
					captureErrCh <- nil
				} else {
					captureErrCh <- readErr
				}
				return
			}
		}
	}()

	// Periodic 1-second telemetry logger.
	logDone := make(chan struct{})
	go func() {
		defer close(logDone)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-streamCtx.Done():
				return
			case <-ticker.C:
				throughputMBs, targetFPS := controller.Snapshot()
				fmt.Printf("[STREAM] Throughput: %.2f MB/s | Target FPS: %d | Sent: %d | Dropped: %d\n",
					throughputMBs, targetFPS, sentFrames.Load(), droppedFrames.Load())
			}
		}
	}()

	// Goroutine 2: Adaptive Sender pacing frames at targetFPS with EMA + AIMD.
	sendErrCh := make(chan error, 1)
	go func() {
		var packetBuf []byte
		var encryptedBuf []byte
		nextSend := time.Now()
		for {
			if wait := time.Until(nextSend); wait > 0 {
				timer := time.NewTimer(wait)
				select {
				case <-streamCtx.Done():
					timer.Stop()
					sendErrCh <- nil
					return
				case <-timer.C:
				}
			}

			var frame []byte
			var ok bool
			select {
			case <-streamCtx.Done():
				sendErrCh <- nil
				return
			case frame, ok = <-latestFrame:
				if !ok {
					sendErrCh <- nil
					return
				}
			}

			sendStart := time.Now()
			packetBuf = encodeStreamFrame(packetBuf, frame, sendStart.UnixMilli())
			encrypted, encErr := crypt.EncryptAEADTo(encryptedBuf, packetBuf, c.dataAEAD)
			if encErr != nil {
				sendErrCh <- fmt.Errorf("encrypt stream frame: %w", encErr)
				return
			}
			encryptedBuf = encrypted

			if writeErr := conn.Send(encrypted); writeErr != nil {
				if streamCtx.Err() != nil {
					sendErrCh <- nil
				} else {
					sendErrCh <- fmt.Errorf("send stream frame: %w", writeErr)
				}
				return
			}

			elapsed := time.Since(sendStart)
			newFPS := controller.RecordSend(len(encrypted), elapsed, time.Now())
			sentFrames.Add(1)

			frameInterval := time.Second / time.Duration(newFPS)
			nextSend = sendStart.Add(frameInterval)
			if now := time.Now(); nextSend.Before(now) {
				nextSend = now
			}
		}
	}()

	sendErr := <-sendErrCh
	cancelStream()
	stopFFmpeg()
	captureErr := <-captureErrCh
	<-logDone

	if sigCtx.Err() != nil {
		fmt.Println("\n[STREAM] Sender stopped cleanly.")
		return nil
	}
	if sendErr != nil {
		return sendErr
	}
	if captureErr != nil {
		return fmt.Errorf("ffmpeg capture failed: %w", captureErr)
	}
	if sentFrames.Load() == 0 {
		detail := stderrTail.String()
		if detail != "" {
			return fmt.Errorf("ffmpeg exited before producing any frames:\n%s", detail)
		}
		return errors.New("ffmpeg exited before producing any frames")
	}
	return nil
}

// mjpegBroker fans out the latest received JPEG frame to all connected HTTP viewers.
type mjpegBroker struct {
	mu      sync.Mutex
	clients map[chan []byte]struct{}
	latest  []byte
	closed  bool
}

func newMJPEGBroker() *mjpegBroker {
	return &mjpegBroker{
		clients: make(map[chan []byte]struct{}),
	}
}

func (b *mjpegBroker) Subscribe() chan []byte {
	ch := make(chan []byte, 1)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		close(ch)
		return ch
	}
	b.clients[ch] = struct{}{}
	if len(b.latest) > 0 {
		ch <- b.latest
	}
	return ch
}

func (b *mjpegBroker) Unsubscribe(ch chan []byte) {
	b.mu.Lock()
	if _, ok := b.clients[ch]; ok {
		delete(b.clients, ch)
		close(ch)
	}
	b.mu.Unlock()
}

func (b *mjpegBroker) Broadcast(frame []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.latest = frame
	for ch := range b.clients {
		pushLatestFrame(ch, frame, nil)
	}
}

func (b *mjpegBroker) ViewerCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.clients)
}

func (b *mjpegBroker) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.closed = true
	for ch := range b.clients {
		delete(b.clients, ch)
		close(ch)
	}
}

func (c *Client) receiveAdaptiveStream() error {
	if err := ValidateStreamReceiveOptions(&c.Options); err != nil {
		return err
	}
	conn := c.connection(0)
	if conn == nil {
		return errors.New("stream connection is not established")
	}
	if c.dataAEAD == nil {
		if len(c.Key) == 0 {
			return errors.New("stream encryption key is not initialized")
		}
		aead, err := crypt.NewAESGCM(c.Key)
		if err != nil {
			return fmt.Errorf("initialize stream cipher: %w", err)
		}
		c.dataAEAD = aead
	}

	c.clearReceiveStatus()

	if rawConn := conn.Connection(); rawConn != nil {
		if tcpConn, ok := rawConn.(*net.TCPConn); ok {
			_ = tcpConn.SetNoDelay(true)
			_ = tcpConn.SetReadBuffer(128 * 1024)
		}
	}

	sigCtx, stopSignals := signal.NotifyContext(c.clientContext(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	streamCtx, cancelStream := context.WithCancel(sigCtx)
	defer cancelStream()

	stopCloseConn := context.AfterFunc(streamCtx, conn.Close)
	defer stopCloseConn()

	broker := newMJPEGBroker()
	defer broker.Close()

	listenAddr := fmt.Sprintf("127.0.0.1:%d", c.Options.ViewPort)
	listener, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return fmt.Errorf("start local stream viewer on %s: %w", listenAddr, err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = io.WriteString(w, `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>croc Adaptive Live Stream</title>
<style>
  html, body { margin: 0; padding: 0; width: 100%; height: 100%; background: #111; display: flex; align-items: center; justify-content: center; }
  img { max-width: 100vw; max-height: 100vh; object-fit: contain; }
</style>
</head>
<body>
  <img src="/stream" alt="croc live stream">
</body>
</html>`)
	})

	mux.HandleFunc("/stream", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "multipart/x-mixed-replace; boundary=frame")
		w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate")
		w.Header().Set("Pragma", "no-cache")
		w.Header().Set("Connection", "close")
		w.WriteHeader(http.StatusOK)

		flusher, _ := w.(http.Flusher)
		if flusher != nil {
			flusher.Flush()
		}
		ch := broker.Subscribe()
		defer broker.Unsubscribe(ch)

		for {
			select {
			case <-r.Context().Done():
				return
			case <-streamCtx.Done():
				return
			case frame, ok := <-ch:
				if !ok {
					return
				}
				if _, err := fmt.Fprintf(w, "--frame\r\nContent-Type: image/jpeg\r\nContent-Length: %d\r\n\r\n", len(frame)); err != nil {
					return
				}
				if _, err := w.Write(frame); err != nil {
					return
				}
				if _, err := w.Write([]byte("\r\n")); err != nil {
					return
				}
				if flusher != nil {
					flusher.Flush()
				}
			}
		}
	})

	httpServer := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	serverErrCh := make(chan error, 1)
	go func() {
		serveErr := httpServer.Serve(listener)
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			serverErrCh <- serveErr
			return
		}
		serverErrCh <- nil
	}()
	defer func() {
		shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancelShutdown()
		_ = httpServer.Shutdown(shutdownCtx)
	}()

	fmt.Printf("\n[STREAM] Live stream viewer ready at: http://localhost:%d/stream\n", c.Options.ViewPort)
	fmt.Printf("[STREAM] (Or open the viewer page at: http://localhost:%d/)\n", c.Options.ViewPort)
	fmt.Println("[STREAM] Press Ctrl+C to stop receiving.")

	var totalFrames atomic.Uint64
	var windowFrames atomic.Uint64
	var latestLatencyMs atomic.Int64

	logDone := make(chan struct{})
	go func() {
		defer close(logDone)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-streamCtx.Done():
				return
			case <-ticker.C:
				fps := windowFrames.Swap(0)
				fmt.Printf("[STREAM] Receiving | FPS: %d | Latency: %d ms | Frames: %d | Viewers: %d\n",
					fps, latestLatencyMs.Load(), totalFrames.Load(), broker.ViewerCount())
			}
		}
	}()

	var recvBuf []byte
	var readErr error
	for {
		if streamCtx.Err() != nil {
			break
		}
		raw, err := conn.ReceiveInto(recvBuf)
		if err != nil {
			readErr = err
			break
		}
		recvBuf = raw
		if bytes.Equal(raw, []byte{1}) {
			log.Trace("got ping")
			continue
		}

		plain, decErr := crypt.DecryptAEADInPlace(raw, c.dataAEAD)
		if decErr != nil {
			readErr = fmt.Errorf("decrypt stream frame: %w", decErr)
			break
		}

		jpegPayload, sentTimestampMs, frameErr := decodeStreamFrame(plain)
		if frameErr != nil {
			readErr = frameErr
			break
		}

		latencyMs := time.Now().UnixMilli() - sentTimestampMs
		latestLatencyMs.Store(latencyMs)
		totalFrames.Add(1)
		windowFrames.Add(1)

		// Copy payload so reusing recvBuf never mutates frames queued for HTTP viewers.
		frameCopy := make([]byte, len(jpegPayload))
		copy(frameCopy, jpegPayload)
		broker.Broadcast(frameCopy)
	}

	cancelStream()
	broker.Close()
	<-logDone

	if sigCtx.Err() != nil {
		fmt.Println("\n[STREAM] Receiver stopped cleanly.")
		return nil
	}
	if readErr != nil {
		if errors.Is(readErr, io.EOF) || errors.Is(readErr, net.ErrClosed) {
			fmt.Println("\n[STREAM] Stream ended by sender.")
			return nil
		}
		return readErr
	}
	select {
	case serveErr := <-serverErrCh:
		return serveErr
	default:
		return nil
	}
}
