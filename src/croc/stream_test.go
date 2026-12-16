package croc

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/comm"
	"github.com/schollz/croc/v11/src/crypt"
	"github.com/stretchr/testify/require"
)

func TestValidateStreamOptions(t *testing.T) {
	opts := Options{StreamMode: "", Webcam: "Integrated Webcam"}
	require.NoError(t, ValidateStreamSendOptions(&opts))
	require.Equal(t, "pip", opts.StreamMode)
	require.Equal(t, 30, opts.MaxFPS)
	require.Equal(t, 2, opts.MinFPS)

	screenOpts := Options{StreamMode: "SCREEN", MaxFPS: 20, MinFPS: 5}
	require.NoError(t, ValidateStreamSendOptions(&screenOpts))
	require.Equal(t, "screen", screenOpts.StreamMode)

	missingCam := Options{StreamMode: "pip"}
	require.Error(t, ValidateStreamSendOptions(&missingCam))

	badFPS := Options{StreamMode: "screen", MinFPS: 15, MaxFPS: 10}
	require.Error(t, ValidateStreamSendOptions(&badFPS))

	badMode := Options{StreamMode: "audio"}
	require.Error(t, ValidateStreamSendOptions(&badMode))

	recvOpts := Options{}
	require.NoError(t, ValidateStreamReceiveOptions(&recvOpts))
	require.Equal(t, 8080, recvOpts.ViewPort)

	badPort := Options{ViewPort: 70000}
	require.Error(t, ValidateStreamReceiveOptions(&badPort))
}

func TestBuildFFmpegArgs(t *testing.T) {
	pipArgs, err := buildFFmpegArgs("pip", "Integrated Webcam", 30)
	require.NoError(t, err)
	require.Contains(t, pipArgs, "nobuffer")
	require.Contains(t, pipArgs, "passthrough")
	require.Contains(t, pipArgs, "gdigrab")
	require.Contains(t, pipArgs, "dshow")
	require.Contains(t, pipArgs, "video=Integrated Webcam")
	require.Contains(t, pipArgs, "[0:v]setpts=PTS-STARTPTS,scale=1280:-1:flags=fast_bilinear[bg];[1:v]setpts=PTS-STARTPTS,scale=320:-1:flags=fast_bilinear[cam];[bg][cam]overlay=W-w-20:H-h-20:shortest=0:repeatlast=1:eof_action=repeat")
	require.Contains(t, pipArgs, "-flush_packets")

	screenArgs, err := buildFFmpegArgs("screen", "", 15)
	require.NoError(t, err)
	require.Contains(t, screenArgs, "gdigrab")
	require.Contains(t, screenArgs, "desktop")
	require.NotContains(t, screenArgs, "dshow")

	camArgs, err := buildFFmpegArgs("cam", "USB Camera", 24)
	require.NoError(t, err)
	require.Contains(t, camArgs, "dshow")
	require.Contains(t, camArgs, "video=USB Camera")
}

func TestEncodeDecodeStreamFrame(t *testing.T) {
	jpeg := []byte{0xFF, 0xD8, 0x01, 0x02, 0x03, 0xFF, 0xD9}
	ts := int64(1734250000123)

	packet := encodeStreamFrame(nil, jpeg, ts)
	require.Len(t, packet, streamFrameHeaderLen+len(jpeg))
	require.Equal(t, uint32(len(jpeg)), binary.BigEndian.Uint32(packet[0:4]))
	require.Equal(t, uint64(ts), binary.BigEndian.Uint64(packet[4:12]))

	gotJPEG, gotTS, err := decodeStreamFrame(packet)
	require.NoError(t, err)
	require.Equal(t, ts, gotTS)
	require.Equal(t, jpeg, gotJPEG)

	_, _, err = decodeStreamFrame(packet[:10])
	require.Error(t, err)

	corrupted := append([]byte(nil), packet...)
	binary.BigEndian.PutUint32(corrupted[0:4], uint32(len(jpeg)+5))
	_, _, err = decodeStreamFrame(corrupted)
	require.Error(t, err)
}

func TestExtractJPEGFramesAcrossChunks(t *testing.T) {
	frame1 := []byte{0xFF, 0xD8, 0x11, 0x22, 0x33, 0xFF, 0xD9}
	frame2 := []byte{0xFF, 0xD8, 0xAA, 0xBB, 0xCC, 0xDD, 0xFF, 0xD9}

	stream := bytes.Join([][]byte{
		{0x00, 0x01, 0x02}, // leading noise
		frame1,
		{0x99}, // inter-frame noise
		frame2,
	}, nil)

	var frames [][]byte
	acc := make([]byte, 0, 64)
	// Feed 1 byte at a time to test split SOI/EOI markers across read boundaries.
	for _, b := range stream {
		acc = append(acc, b)
		acc = extractJPEGFrames(acc, func(f []byte) {
			frames = append(frames, f)
		})
	}
	require.Len(t, frames, 2)
	require.Equal(t, frame1, frames[0])
	require.Equal(t, frame2, frames[1])
}

func TestPushLatestFrameDropsOldest(t *testing.T) {
	ch := make(chan []byte, 1)
	var dropped atomic.Uint64

	pushLatestFrame(ch, []byte("frame-1"), &dropped)
	pushLatestFrame(ch, []byte("frame-2"), &dropped)
	pushLatestFrame(ch, []byte("frame-3"), &dropped)

	require.Equal(t, uint64(2), dropped.Load())
	got := <-ch
	require.Equal(t, []byte("frame-3"), got)
}

func TestAdaptiveFPSControllerAIMD(t *testing.T) {
	ctrl := newAdaptiveFPSController(2, 30)
	now := time.Unix(1700000000, 0)

	// Congestion: elapsed (100ms) > budget (1/30s = 33.3ms) => multiplicative decrease (0.75x).
	fps := ctrl.RecordSend(50*1024, 100*time.Millisecond, now)
	require.Equal(t, 22, fps)

	// Sustained congestion reduces down to minFPS.
	for i := 1; i <= 15; i++ {
		fps = ctrl.RecordSend(50*1024, 900*time.Millisecond, now.Add(time.Duration(i)*time.Second))
	}
	require.Equal(t, 2, fps) // clamped at minFPS

	// Network becomes stable for < 2s: FPS must not increase yet.
	stableStart := now.Add(20 * time.Second)
	fps = ctrl.RecordSend(50*1024, 10*time.Millisecond, stableStart)
	require.Equal(t, 2, fps)
	fps = ctrl.RecordSend(50*1024, 10*time.Millisecond, stableStart.Add(1500*time.Millisecond))
	require.Equal(t, 2, fps)

	// Stable for >= 2s: additive increase by +2 FPS.
	fps = ctrl.RecordSend(50*1024, 10*time.Millisecond, stableStart.Add(2200*time.Millisecond))
	require.Equal(t, 4, fps)

	// Another 2s of stability: +2 FPS again.
	fps = ctrl.RecordSend(50*1024, 10*time.Millisecond, stableStart.Add(4300*time.Millisecond))
	require.Equal(t, 6, fps)

	mbps, target := ctrl.Snapshot()
	require.Equal(t, 6, target)
	require.Greater(t, mbps, 0.0)
}

func TestReceiveAdaptiveStreamServesMJPEGOverEncryptedComm(t *testing.T) {
	// Find a free localhost port for the HTTP MJPEG viewer.
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := probe.Addr().(*net.TCPAddr).Port
	require.NoError(t, probe.Close())

	senderNetConn, receiverNetConn := net.Pipe()
	defer senderNetConn.Close()
	defer receiverNetConn.Close()

	key := bytes.Repeat([]byte{0x42}, 32)
	senderAEAD, err := crypt.NewAESGCM(key)
	require.NoError(t, err)
	receiverAEAD, err := crypt.NewAESGCM(key)
	require.NoError(t, err)

	ctx := t.Context()

	receiver := &Client{
		Options: Options{
			Stream:   true,
			ViewPort: port,
		},
		Key:      key,
		dataAEAD: receiverAEAD,
		conn:     []*comm.Comm{comm.New(receiverNetConn)},
		stop:     newStop(ctx),
	}

	recvDone := make(chan error, 1)
	go func() {
		recvDone <- receiver.receiveAdaptiveStream()
	}()

	// Wait until the local HTTP viewer is accepting connections.
	streamURL := fmt.Sprintf("http://127.0.0.1:%d/stream", port)
	var resp *http.Response
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		resp, err = http.Get(streamURL)
		if err == nil {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, "multipart/x-mixed-replace; boundary=frame", resp.Header.Get("Content-Type"))

	// Send one encrypted framed JPEG over comm.Comm from the sender side.
	sampleJPEG := []byte{0xFF, 0xD8, 0xDE, 0xAD, 0xBE, 0xEF, 0xFF, 0xD9}
	framed := encodeStreamFrame(nil, sampleJPEG, time.Now().UnixMilli())
	encrypted, err := crypt.EncryptAEAD(framed, senderAEAD)
	require.NoError(t, err)

	senderComm := comm.New(senderNetConn)
	require.NoError(t, senderComm.Send(encrypted))

	expectedPart := fmt.Sprintf("--frame\r\nContent-Type: image/jpeg\r\nContent-Length: %d\r\n\r\n%s\r\n", len(sampleJPEG), string(sampleJPEG))
	partBuf := make([]byte, len(expectedPart))
	_, err = io.ReadFull(resp.Body, partBuf)
	require.NoError(t, err)
	require.Equal(t, expectedPart, string(partBuf))

	// Closing the sender connection cleanly ends the receiver.
	senderComm.Close()
	select {
	case recvErr := <-recvDone:
		require.NoError(t, recvErr)
	case <-time.After(3 * time.Second):
		t.Fatal("receiveAdaptiveStream did not stop after sender disconnected")
	}

	require.True(t, strings.Contains(string(partBuf), "--frame"))
}
