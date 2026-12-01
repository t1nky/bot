package bot

import (
	"bytes"
	"io"
)

// requestBody is a multipart body that holds its fields in memory and reads each file
// from its source while the request is sent, so an upload never sits in memory whole.
type requestBody struct {
	sent []io.Reader
	tail *bytes.Buffer
}

func newRequestBody() *requestBody {
	return &requestBody{tail: &bytes.Buffer{}}
}

func (b *requestBody) Write(p []byte) (int, error) {
	return b.tail.Write(p)
}

// streamFile places file after the bytes written so far.
func (b *requestBody) streamFile(file io.Reader) {
	b.sent = append(b.sent, b.tail, file)
	b.tail = &bytes.Buffer{}
}

// reader is a *bytes.Reader for a body without files: net/http then sets ContentLength
// and GetBody, and HTTP/2 can send the request again after GOAWAY. A body with a file
// is read once, so that request is not sent again.
func (b *requestBody) reader() io.Reader {
	if len(b.sent) == 0 {
		return bytes.NewReader(b.tail.Bytes())
	}
	return io.MultiReader(append(b.sent, b.tail)...)
}
