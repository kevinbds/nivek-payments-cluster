package s3

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// Client talks to one S3 endpoint, path style.
type Client struct {
	Endpoint    string
	HTTP        *http.Client
	Credentials Credentials
}

// FromEnv reads S3_ENDPOINT (default http://object-store:8080), AWS_REGION,
// AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY.
func FromEnv() *Client {
	return &Client{
		Endpoint:    strings.TrimRight(platform.Env("S3_ENDPOINT", "http://object-store:8080"), "/"),
		HTTP:        &http.Client{Timeout: 2 * time.Minute, Transport: Transport(platform.Transport())},
		Credentials: Credentials{AccessKey: os.Getenv("AWS_ACCESS_KEY_ID"), SecretKey: os.Getenv("AWS_SECRET_ACCESS_KEY"), Region: platform.Env("AWS_REGION", "us-east-1")},
	}
}

// Transport adds a span to each request, like service.HTTPClient, but does not
// call an answer an error when the caller asked for it: whether an object
// exists, or whether it is still the version that a write depends on.
func Transport(base http.RoundTripper) http.RoundTripper {
	return otelhttp.NewTransport(expected{base})
}

type expected struct{ http.RoundTripper }

func (e expected) RoundTrip(r *http.Request) (*http.Response, error) {
	res, err := e.RoundTripper.RoundTrip(r)
	if err != nil {
		return res, err
	}
	conditional := r.Header.Get("If-Match") != "" || r.Header.Get("If-None-Match") != ""
	switch res.StatusCode {
	case http.StatusNotFound:
		if r.Method == http.MethodPut || r.Method == http.MethodPost {
			return res, nil // there is no bucket, or no upload
		}
	case http.StatusPreconditionFailed, http.StatusConflict:
		if !conditional {
			return res, nil
		}
	default:
		return res, nil
	}
	// Ok is final, so the error that otelhttp sets for every 4xx has no effect.
	trace.SpanFromContext(r.Context()).SetStatus(codes.Ok, "")
	return res, nil
}

// Wait returns when the store is there. Any answer below 500 will do, because
// /readyz is only a route of ours. The requests leave no trace: nothing has
// failed when a pod starts before the store does.
func (c *Client) Wait(ctx context.Context) error {
	u, err := url.Parse(c.Endpoint)
	if err != nil {
		return fmt.Errorf("S3_ENDPOINT: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" || u.Host == "" {
		return fmt.Errorf("S3_ENDPOINT is %q and must be a URL such as http://object-store:8080", c.Endpoint)
	}
	probe := platform.HTTPClient(5 * time.Second)
	defer probe.CloseIdleConnections()
	return platform.WaitFor(ctx, "object store", func(error) bool { return false }, func() error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.Endpoint+"/readyz", nil)
		if err != nil {
			return err
		}
		res, err := probe.Do(req)
		if err != nil {
			return err
		}
		_ = res.Body.Close()
		if res.StatusCode >= http.StatusInternalServerError {
			return fmt.Errorf("%s: status %d", req.URL, res.StatusCode)
		}
		return nil
	})
}

// Error is an answer that is not a success.
type Error struct {
	Status  int `xml:"-"`
	Code    string
	Message string
}

func (e *Error) Error() string { return fmt.Sprintf("s3: %d %s: %s", e.Status, e.Code, e.Message) }

// Is matches ErrNotFound and ErrPrecondition by status.
func (e *Error) Is(target error) bool {
	return target == ErrNotFound && e.Status == http.StatusNotFound ||
		target == ErrPrecondition && (e.Status == http.StatusPreconditionFailed || e.Status == http.StatusConflict)
}

// Errors to test with errors.Is.
var (
	ErrNotFound     = errors.New("s3: not found")
	ErrPrecondition = errors.New("s3: precondition failed")
)

// Info describes an object.
type Info struct {
	Key          string
	Size         int64
	ETag         string
	LastModified time.Time
}

// Condition makes a write depend on the current version of the object.
type Condition struct {
	Absent bool
	ETag   string
}

type request struct {
	method, bucket, key string
	query               url.Values
	header              http.Header
	body                []byte
	// once is for writes whose outcome would be ambiguous after a retry.
	once bool
}

func (c *Client) do(ctx context.Context, q request) (*http.Response, error) {
	const attempts = 5
	for n := 1; ; n++ {
		res, err := c.send(ctx, q)
		if err == nil && res.StatusCode < 300 {
			return res, nil
		}
		if err == nil {
			e := &Error{Status: res.StatusCode, Code: http.StatusText(res.StatusCode)}
			b, _ := io.ReadAll(io.LimitReader(res.Body, 64<<10))
			_ = res.Body.Close()
			_ = xml.Unmarshal(b, e)
			err = e
			if res.StatusCode < 500 && res.StatusCode != http.StatusTooManyRequests {
				return nil, err
			}
		}
		if q.once || n == attempts || ctx.Err() != nil {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, errors.Join(ctx.Err(), err)
		case <-time.After(50 * time.Millisecond << n):
		}
	}
}

func (c *Client) send(ctx context.Context, q request) (*http.Response, error) {
	path := "/" + q.bucket
	if q.key != "" {
		path += "/" + q.key
	}
	r, err := http.NewRequestWithContext(ctx, q.method, c.Endpoint, bytes.NewReader(q.body))
	if err != nil {
		return nil, err
	}
	r.URL.Path, r.URL.RawPath, r.URL.RawQuery = path, Escape(path, true), canonicalQuery(q.query)
	for k, v := range q.header {
		r.Header[k] = v
	}
	sum := sha256.Sum256(q.body)
	c.Credentials.Sign(r, hex.EncodeToString(sum[:]), time.Now())
	return c.HTTP.Do(r)
}

func info(key string, res *http.Response) Info {
	at, _ := http.ParseTime(res.Header.Get("Last-Modified"))
	return Info{Key: key, Size: res.ContentLength, ETag: strings.Trim(res.Header.Get("ETag"), `"`), LastModified: at}
}

// Get reads a whole object. Use it for small ones.
func (c *Client) Get(ctx context.Context, bucket, key string) ([]byte, Info, error) {
	return c.read(ctx, request{method: http.MethodGet, bucket: bucket, key: key})
}

// GetRange reads n bytes from an offset.
func (c *Client) GetRange(ctx context.Context, bucket, key string, offset, n int64) ([]byte, error) {
	b, _, err := c.read(ctx, request{method: http.MethodGet, bucket: bucket, key: key,
		header: http.Header{"Range": {fmt.Sprintf("bytes=%d-%d", offset, offset+n-1)}}})
	if err == nil && int64(len(b)) != n {
		err = io.ErrUnexpectedEOF
	}
	return b, err
}

// read retries when the connection breaks in the middle of the body.
func (c *Client) read(ctx context.Context, q request) ([]byte, Info, error) {
	for n := 1; ; n++ {
		res, err := c.do(ctx, q)
		if err != nil {
			return nil, Info{}, err
		}
		b, err := io.ReadAll(res.Body)
		_ = res.Body.Close()
		if err == nil || n == 3 || ctx.Err() != nil {
			return b, info(q.key, res), err
		}
	}
}

// Head returns the metadata of an object.
func (c *Client) Head(ctx context.Context, bucket, key string) (Info, error) {
	res, err := c.do(ctx, request{method: http.MethodHead, bucket: bucket, key: key})
	if err != nil {
		return Info{}, err
	}
	_ = res.Body.Close()
	return info(key, res), nil
}

// Put stores an object and returns its ETag. A conditional Put is never
// retried here: when the connection breaks nobody knows if it happened, and a
// second attempt would see its own first one as a conflict. The caller has to
// read the object to find out.
func (c *Client) Put(ctx context.Context, bucket, key string, body []byte, cond Condition) (string, error) {
	q := request{method: http.MethodPut, bucket: bucket, key: key, body: body, header: http.Header{}, once: cond != Condition{}}
	if cond.Absent {
		q.header.Set("If-None-Match", "*")
	}
	if cond.ETag != "" {
		q.header.Set("If-Match", `"`+cond.ETag+`"`)
	}
	res, err := c.do(ctx, q)
	if err != nil {
		return "", err
	}
	_ = res.Body.Close()
	return info(key, res).ETag, nil
}

// Delete removes an object. A missing one is not an error.
func (c *Client) Delete(ctx context.Context, bucket, key string) error {
	res, err := c.do(ctx, request{method: http.MethodDelete, bucket: bucket, key: key})
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		return err
	}
	return res.Body.Close()
}

// List yields every object under a prefix. With a delimiter, a group of keys
// shows up once, as an Info that has only the common prefix in Key.
func (c *Client) List(ctx context.Context, bucket, prefix, delimiter string) iter.Seq2[Info, error] {
	return func(yield func(Info, error) bool) {
		q := url.Values{"list-type": {"2"}, "prefix": {prefix}}
		if delimiter != "" {
			q.Set("delimiter", delimiter)
		}
		for {
			b, _, err := c.read(ctx, request{method: http.MethodGet, bucket: bucket, query: q})
			var page struct {
				Contents              []Info
				CommonPrefixes        []struct{ Prefix string }
				NextContinuationToken string
			}
			if err == nil {
				err = xml.Unmarshal(b, &page)
			}
			if err != nil {
				yield(Info{}, err)
				return
			}
			for _, p := range page.CommonPrefixes {
				if !yield(Info{Key: p.Prefix}, nil) {
					return
				}
			}
			for _, o := range page.Contents {
				o.ETag = strings.Trim(o.ETag, `"`)
				if !yield(o, nil) {
					return
				}
			}
			if page.NextContinuationToken == "" {
				return
			}
			q.Set("continuation-token", page.NextContinuationToken)
		}
	}
}

// partSize is above the 5 MiB that S3 requires for every part but the last.
const partSize = 8 << 20

// Upload writes an object of unknown size with bounded memory: up to partSize
// goes as one PUT, more becomes a multipart upload. Nothing is visible before
// Close returns nil.
type Upload struct {
	c           *Client
	ctx         context.Context
	bucket, key string
	buf         []byte
	id          string
	etags       []string
	size        int64
	err         error
}

// Create starts an upload.
func (c *Client) Create(ctx context.Context, bucket, key string) *Upload {
	return &Upload{c: c, ctx: ctx, bucket: bucket, key: key}
}

// Size is how many bytes were written so far.
func (u *Upload) Size() int64 { return u.size }

func (u *Upload) Write(p []byte) (int, error) {
	written := 0
	for len(p) > 0 && u.err == nil {
		n := min(len(p), partSize-len(u.buf))
		u.buf = append(u.buf, p[:n]...)
		p, written = p[n:], written+n
		if len(u.buf) == partSize {
			u.err = u.flush()
		}
	}
	u.size += int64(written)
	return written, u.err
}

func (u *Upload) flush() error {
	if u.id == "" {
		b, _, err := u.c.read(u.ctx, request{method: http.MethodPost, bucket: u.bucket, key: u.key, query: url.Values{"uploads": {""}}})
		var started struct{ UploadId string }
		if err == nil {
			err = xml.Unmarshal(b, &started)
		}
		if err != nil {
			return err
		}
		u.id = started.UploadId
	}
	res, err := u.c.do(u.ctx, request{method: http.MethodPut, bucket: u.bucket, key: u.key, body: u.buf,
		query: url.Values{"uploadId": {u.id}, "partNumber": {strconv.Itoa(len(u.etags) + 1)}}})
	if err != nil {
		return err
	}
	_ = res.Body.Close()
	u.etags = append(u.etags, res.Header.Get("ETag"))
	// Not reused: the transport may still read the body after the answer.
	u.buf = make([]byte, 0, partSize)
	return nil
}

// Close publishes the object.
func (u *Upload) Close() error {
	if u.err != nil {
		u.Abort()
		return u.err
	}
	u.err = errors.New("s3: upload is closed")
	if u.id == "" {
		_, err := u.c.Put(u.ctx, u.bucket, u.key, u.buf, Condition{})
		return err
	}
	if len(u.buf) > 0 {
		if err := u.flush(); err != nil {
			u.Abort()
			return err
		}
	}
	type part struct {
		PartNumber int
		ETag       string
	}
	var body struct {
		XMLName xml.Name `xml:"CompleteMultipartUpload"`
		Part    []part
	}
	for i, etag := range u.etags {
		body.Part = append(body.Part, part{i + 1, etag})
	}
	b, err := xml.Marshal(body)
	if err != nil {
		return err
	}
	b, _, err = u.c.read(u.ctx, request{method: http.MethodPost, bucket: u.bucket, key: u.key, query: url.Values{"uploadId": {u.id}}, body: b})
	if err == nil {
		err = completed(b)
	}
	if errors.Is(err, ErrNotFound) {
		// A retry after a lost answer finds the upload gone. The key is unique
		// per upload, so an object there is ours.
		if got, head := u.c.Head(u.ctx, u.bucket, u.key); head == nil && got.Size == u.size {
			return nil
		}
	}
	// Without an answer the object may be there, and asking a store that does
	// not answer once more would only take time.
	if _, answered := errors.AsType[*Error](err); answered {
		u.Abort()
	}
	return err
}

// completed reads the answer to the end of a multipart upload. S3 may send the
// status 200 before it is done, and then an error in the body.
func completed(body []byte) error {
	var answer struct {
		XMLName             xml.Name
		Code, Message, ETag string
	}
	switch err := xml.Unmarshal(body, &answer); {
	case err != nil:
		answer.Code, answer.Message = "MalformedXML", err.Error()
	case answer.XMLName.Local == "Error":
	case answer.ETag == "":
		answer.Code, answer.Message = "MalformedXML", "no ETag"
	default:
		return nil
	}
	return &Error{Status: http.StatusInternalServerError, Code: answer.Code, Message: answer.Message}
}

// Abort gives up and removes the parts. It is safe after Close.
func (u *Upload) Abort() {
	if u.err == nil {
		u.err = errors.New("s3: upload aborted")
	}
	if u.id != "" {
		res, err := u.c.do(context.WithoutCancel(u.ctx), request{method: http.MethodDelete, bucket: u.bucket, key: u.key, query: url.Values{"uploadId": {u.id}}})
		if err == nil {
			_ = res.Body.Close()
		}
	}
}
