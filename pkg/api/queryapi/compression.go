package queryapi

import (
	"io"
	"net/http"
	"strings"

	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zlib"
	"github.com/klauspost/compress/zstd"
)

const (
	acceptEncodingHeader  = "Accept-Encoding"
	contentEncodingHeader = "Content-Encoding"
	gzipEncoding          = "gzip"
	deflateEncoding       = "deflate"
	snappyEncoding        = "snappy"
	zstdEncoding          = "zstd"
)

// Wrapper around http.Handler which adds suitable response compression based
// on the client's Accept-Encoding headers. Error responses (status code 400 or
// above) are not compressed, so they stay readable wherever the response body
// is logged, and neither are responses which must not have a body.
type compressedResponseWriter struct {
	http.ResponseWriter
	writer      io.Writer
	encoding    string
	wroteHeader bool
}

// Sends an HTTP response header with the provided status code, and enables
// the compression unless the response is an error or has no body.
func (c *compressedResponseWriter) WriteHeader(statusCode int) {
	if !c.wroteHeader {
		c.wroteHeader = true
		if statusCode < http.StatusBadRequest && statusCode != http.StatusNoContent && statusCode != http.StatusNotModified {
			c.startCompression()
		}
	}
	c.ResponseWriter.WriteHeader(statusCode)
}

// Writes HTTP response content data.
func (c *compressedResponseWriter) Write(p []byte) (int, error) {
	if !c.wroteHeader {
		c.WriteHeader(http.StatusOK)
	}
	return c.writer.Write(p)
}

func (c *compressedResponseWriter) startCompression() {
	switch c.encoding {
	case zstdEncoding:
		encoder, err := zstd.NewWriter(c.ResponseWriter)
		if err != nil {
			return
		}
		c.writer = encoder
	case snappyEncoding:
		c.writer = snappy.NewBufferedWriter(c.ResponseWriter)
	case gzipEncoding:
		c.writer = gzip.NewWriter(c.ResponseWriter)
	case deflateEncoding:
		c.writer = zlib.NewWriter(c.ResponseWriter)
	default:
		return
	}
	c.Header().Set(contentEncodingHeader, c.encoding)
}

// Closes the compressedResponseWriter and ensures to flush all data before.
func (c *compressedResponseWriter) Close() {
	if zstdWriter, ok := c.writer.(*zstd.Encoder); ok {
		zstdWriter.Flush()
	}
	if snappyWriter, ok := c.writer.(*snappy.Writer); ok {
		snappyWriter.Flush()
	}
	if zlibWriter, ok := c.writer.(*zlib.Writer); ok {
		zlibWriter.Flush()
	}
	if gzipWriter, ok := c.writer.(*gzip.Writer); ok {
		gzipWriter.Flush()
	}
	if closer, ok := c.writer.(io.Closer); ok {
		defer closer.Close()
	}
}

// Constructs a new compressedResponseWriter based on client request headers.
// The compression starts with the response header.
func newCompressedResponseWriter(writer http.ResponseWriter, req *http.Request) *compressedResponseWriter {
	encodings := strings.SplitSeq(req.Header.Get(acceptEncodingHeader), ",")
	for encoding := range encodings {
		switch encoding = strings.TrimSpace(encoding); encoding {
		case zstdEncoding, snappyEncoding, gzipEncoding, deflateEncoding:
			return &compressedResponseWriter{ResponseWriter: writer, writer: writer, encoding: encoding}
		}
	}
	return &compressedResponseWriter{ResponseWriter: writer, writer: writer}
}

// CompressionHandler is a wrapper around http.Handler which adds suitable
// response compression based on the client's Accept-Encoding headers.
type CompressionHandler struct {
	Handler http.Handler
}

// ServeHTTP adds compression to the original http.Handler's ServeHTTP() method.
func (c CompressionHandler) ServeHTTP(writer http.ResponseWriter, req *http.Request) {
	compWriter := newCompressedResponseWriter(writer, req)
	c.Handler.ServeHTTP(compWriter, req)
	compWriter.Close()
}
