package bot

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-telegram/bot/models"
)

const streamedUploadBytes = 200 << 20

var errFileNotStreamed = errors.New("the server got no file bytes before the file was read to the end")

// stallingUpload hands out its first chunk, then waits until the server has received
// file bytes. A body built in memory reads the whole file before it sends anything, so
// it fails here instead of passing by chance.
type stallingUpload struct {
	left     int64
	sentOnce bool
	received <-chan struct{}
}

func (r *stallingUpload) Read(p []byte) (int, error) {
	if r.left == 0 {
		return 0, io.EOF
	}
	if r.sentOnce {
		select {
		case <-r.received:
		case <-time.After(5 * time.Second):
			return 0, errFileNotStreamed
		}
	}
	r.sentOnce = true
	if int64(len(p)) > r.left {
		p = p[:r.left]
	}
	for i := range p {
		p[i] = 0
	}
	r.left -= int64(len(p))
	return len(p), nil
}

func Test_rawRequest_streamsFileWithoutHoldingItInMemory(t *testing.T) {
	type upload struct {
		fileBytes int64
		caption   string
	}
	received := make(chan struct{})
	var receivedOnce sync.Once
	uploads := make(chan upload, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var got upload
		_, params, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
		mr := multipart.NewReader(r.Body, params["boundary"])
		for {
			part, err := mr.NextPart()
			if err != nil {
				break
			}
			switch part.FormName() {
			case "video":
				chunk := make([]byte, 32<<10)
				for {
					n, errRead := part.Read(chunk)
					got.fileBytes += int64(n)
					if n > 0 {
						receivedOnce.Do(func() { close(received) })
					}
					if errRead != nil {
						break
					}
				}
			case "caption":
				caption, _ := io.ReadAll(part)
				got.caption = string(caption)
			}
		}
		uploads <- got
		_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":1}}`))
	}))
	defer srv.Close()

	b, err := New("XXX", WithSkipGetMe(), WithServerURL(srv.URL), WithHTTPClient(time.Minute, srv.Client()))
	if err != nil {
		t.Fatal(err)
	}

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	_, err = b.SendVideo(context.Background(), &SendVideoParams{
		ChatID:  1,
		Caption: "after the file",
		Video: &models.InputFileUpload{
			Filename: "video.mp4",
			Data:     &stallingUpload{left: streamedUploadBytes, received: received},
		},
	})
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	if got := <-uploads; got.fileBytes != streamedUploadBytes || got.caption != "after the file" {
		t.Fatalf("server got %d file bytes and caption %q", got.fileBytes, got.caption)
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > streamedUploadBytes/8 {
		t.Fatalf("a %d MB upload allocated %d MB", streamedUploadBytes>>20, allocated>>20)
	}
}

// The streamed body must carry the same bytes the in-memory form writes, across file
// parts, attach:// references to one reused reader, thumbnails and file ids.
func Test_requestBody_matchesInMemoryForm(t *testing.T) {
	cases := []struct {
		name   string
		params func() any
	}{
		{
			name: "video with thumbnail and a field after the file",
			params: func() any {
				return &SendVideoParams{
					ChatID:    1,
					Video:     &models.InputFileUpload{Filename: "video.mp4", Data: strings.NewReader("video-bytes")},
					Thumbnail: &models.InputFileUpload{Filename: "thumb.jpg", Data: strings.NewReader("thumb-bytes")},
					Caption:   "caption",
				}
			},
		},
		{
			name: "album with a reused reader, a thumbnail and a file id",
			params: func() any {
				clip := strings.NewReader("clip-bytes")
				return &SendMediaGroupParams{
					ChatID: 1,
					Media: []models.InputMedia{
						&models.InputMediaVideo{
							Media:           "attach://clip",
							MediaAttachment: clip,
							Thumbnail:       &models.InputFileUpload{Filename: "clip-thumb.jpg", Data: strings.NewReader("thumb-bytes")},
						},
						&models.InputMediaVideo{Media: "attach://clip", MediaAttachment: clip},
						&models.InputMediaPhoto{Media: "AgACAgIAAxkBAAI"},
						&models.InputMediaPhoto{Media: "attach://photo", MediaAttachment: strings.NewReader("photo-bytes")},
					},
				}
			},
		},
		{
			name: "paid media",
			params: func() any {
				return &SendPaidMediaParams{
					ChatID:    1,
					StarCount: 50,
					Media: []models.InputPaidMedia{
						&models.InputPaidMediaVideo{Media: "attach://paid", MediaAttachment: strings.NewReader("paid-bytes")},
					},
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var inMemory bytes.Buffer
			eager := multipart.NewWriter(&inMemory)
			if err := eager.SetBoundary("boundary"); err != nil {
				t.Fatal(err)
			}
			if _, err := buildRequestForm(eager, tc.params()); err != nil {
				t.Fatalf("in-memory form: %v", err)
			}
			if err := eager.Close(); err != nil {
				t.Fatal(err)
			}

			body := newRequestBody()
			streamed := multipart.NewWriter(body)
			if err := streamed.SetBoundary("boundary"); err != nil {
				t.Fatal(err)
			}
			form := newRequestForm(streamed)
			form.streamFile = body.streamFile
			if _, err := fillRequestForm(form, tc.params()); err != nil {
				t.Fatalf("streamed form: %v", err)
			}
			if err := streamed.Close(); err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(body.reader())
			if err != nil {
				t.Fatal(err)
			}

			if !bytes.Equal(got, inMemory.Bytes()) {
				t.Fatalf("streamed body differs from the in-memory form\nstreamed:\n%s\nin memory:\n%s", got, inMemory.Bytes())
			}
		})
	}
}

// A file sent by file id is a plain field, so its request stays replayable.
func Test_rawRequest_setsGetBodyForFileID(t *testing.T) {
	cm := &clientMock{}
	b := &Bot{token: "XXX", client: cm}

	err := b.rawRequest(context.Background(), "sendPhoto", &SendPhotoParams{
		ChatID: 1,
		Photo:  &models.InputFileString{Data: "AgACAgIAAxkBAAI"},
	}, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cm.gotReq.GetBody == nil || cm.gotReq.ContentLength <= 0 {
		t.Fatalf("GetBody set: %v, ContentLength: %d", cm.gotReq.GetBody != nil, cm.gotReq.ContentLength)
	}
}

// goAwayFirstConn answers the first request on its first connection with GOAWAY, as a
// draining HTTP/2 server does. Every later connection goes to the real server.
type goAwayFirstConn struct {
	net.Listener
	tlsConfig func() *tls.Config
	refused   int32
}

func (l *goAwayFirstConn) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil || !atomic.CompareAndSwapInt32(&l.refused, 0, 1) {
		return conn, err
	}
	go refuseWithGoAway(tls.Server(conn, l.tlsConfig()))
	return l.Listener.Accept()
}

func refuseWithGoAway(conn *tls.Conn) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	const frameHeaderLen, frameHeaders, frameSettings, frameGoAway = 9, 0x1, 0x4, 0x7
	preface := make([]byte, len("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"))
	if _, err := io.ReadFull(conn, preface); err != nil {
		return
	}
	if _, err := conn.Write([]byte{0, 0, 0, frameSettings, 0, 0, 0, 0, 0}); err != nil {
		return
	}
	header := make([]byte, frameHeaderLen)
	for {
		if _, err := io.ReadFull(conn, header); err != nil {
			return
		}
		length := int64(header[0])<<16 | int64(header[1])<<8 | int64(header[2])
		if _, err := io.CopyN(io.Discard, conn, length); err != nil {
			return
		}
		if header[3] == frameHeaders {
			break
		}
	}
	// Last stream id 0: the server processed no stream, so the client may send it again.
	goAway := []byte{0, 0, 8, frameGoAway, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}
	if _, err := conn.Write(goAway); err != nil {
		return
	}
	_, _ = io.Copy(io.Discard, conn)
}

func Test_rawRequest_replaysRequestWithoutFileAfterGoAway(t *testing.T) {
	texts := make(chan string, 2)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		texts <- r.FormValue("text")
		_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":1}}`))
	}))
	srv.EnableHTTP2 = true
	listener := &goAwayFirstConn{Listener: srv.Listener}
	listener.tlsConfig = func() *tls.Config { return srv.TLS }
	srv.Listener = listener
	srv.StartTLS()
	defer srv.Close()

	b, err := New("XXX", WithSkipGetMe(), WithServerURL(srv.URL), WithHTTPClient(time.Minute, srv.Client()))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.SendMessage(context.Background(), &SendMessageParams{ChatID: 1, Text: "hello"}); err != nil {
		t.Fatalf("send: %v", err)
	}
	if atomic.LoadInt32(&listener.refused) != 1 {
		t.Fatal("the first connection was not refused with GOAWAY")
	}
	if len(texts) != 1 || <-texts != "hello" {
		t.Fatalf("the server did not get exactly one replayed request")
	}
}
