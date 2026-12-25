//go:build !js

package objectstore

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/kevinbds/nivek-payments-cluster/internal/objectstore/s3"
)

// serve returns the URL of a store that requires signed requests.
func serve(t *testing.T, wrap func(http.Handler) http.Handler) (string, s3.Credentials) {
	t.Helper()
	cred := s3.Credentials{AccessKey: "test", SecretKey: "secret", Region: "us-east-1"}
	var h http.Handler = Handler{Store: open(t, t.TempDir()), Credentials: cred}
	if wrap != nil {
		h = wrap(h)
	}
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv.URL, cred
}

func sdk(url, secret string) *awss3.Client {
	return awss3.New(awss3.Options{Region: "us-east-1", BaseEndpoint: aws.String(url), UsePathStyle: true, RetryMaxAttempts: 1,
		Credentials: credentials.NewStaticCredentialsProvider("test", secret, "")})
}

func code(err error) string {
	var api smithy.APIError
	if errors.As(err, &api) {
		return api.ErrorCode()
	}
	return fmt.Sprint(err)
}

func TestAWSClient(t *testing.T) {
	url, _ := serve(t, nil)
	ctx, c, b := t.Context(), sdk(url, "secret"), aws.String("lake")
	key := aws.String("bronze/payments/data/day=2026-01-02/ü +%&.parquet")

	put, err := c.PutObject(ctx, &awss3.PutObjectInput{Bucket: b, Key: key, Body: strings.NewReader("0123456789"), IfNoneMatch: aws.String("*"), ContentType: aws.String("text/plain")})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.PutObject(ctx, &awss3.PutObjectInput{Bucket: b, Key: key, Body: strings.NewReader("x"), IfNoneMatch: aws.String("*")}); code(err) != "PreconditionFailed" {
		t.Fatalf("second create: %v", err)
	}
	if _, err := c.PutObject(ctx, &awss3.PutObjectInput{Bucket: b, Key: key, Body: strings.NewReader("x"), IfMatch: aws.String(`"stale"`)}); code(err) != "PreconditionFailed" {
		t.Fatalf("stale If-Match: %v", err)
	}
	head, err := c.HeadObject(ctx, &awss3.HeadObjectInput{Bucket: b, Key: key})
	if err != nil || *head.ETag != *put.ETag || *head.ContentLength != 10 || *head.ContentType != "text/plain" {
		t.Fatalf("head: %+v %v", head, err)
	}
	for spec, want := range map[string]string{"bytes=2-4": "234", "bytes=7-": "789", "bytes=-2": "89", "bytes=8-100": "89"} {
		got, err := c.GetObject(ctx, &awss3.GetObjectInput{Bucket: b, Key: key, Range: aws.String(spec)})
		if err != nil {
			t.Fatal(spec, err)
		}
		if body, _ := io.ReadAll(got.Body); string(body) != want {
			t.Fatalf("%s = %q, want %q", spec, body, want)
		}
	}
	var api interface{ HTTPStatusCode() int }
	if _, err := c.GetObject(ctx, &awss3.GetObjectInput{Bucket: b, Key: key, Range: aws.String("bytes=10-")}); !errors.As(err, &api) || api.HTTPStatusCode() != 416 {
		t.Fatalf("range past the end: %v", err)
	}
	if _, err := c.PutObject(ctx, &awss3.PutObjectInput{Bucket: b, Key: key, Body: strings.NewReader("new"), IfMatch: put.ETag}); err != nil {
		t.Fatalf("If-Match with the current version: %v", err)
	}
	if _, err := c.DeleteObject(ctx, &awss3.DeleteObjectInput{Bucket: b, Key: key}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.GetObject(ctx, &awss3.GetObjectInput{Bucket: b, Key: key}); code(err) != "NoSuchKey" {
		t.Fatalf("get after delete: %v", err)
	}
	if _, err := c.GetObjectTagging(ctx, &awss3.GetObjectTaggingInput{Bucket: b, Key: key}); code(err) != "NotImplemented" {
		t.Fatalf("an unknown operation must say so: %v", err)
	}
	if _, err := sdk(url, "wrong").HeadBucket(ctx, &awss3.HeadBucketInput{Bucket: b}); err == nil {
		t.Fatal("a wrong secret was accepted")
	}
}

func TestAWSListPages(t *testing.T) {
	url, _ := serve(t, nil)
	ctx, c, b := t.Context(), sdk(url, "secret"), aws.String("lake")
	for i := range 23 {
		k := fmt.Sprintf("t/data/%02d", i)
		if i%4 == 0 {
			k = fmt.Sprintf("t/data/%02d/x/%d", i, i)
		}
		for _, key := range []string{k, k + "0/more"}[:1+i%2] {
			if _, err := c.PutObject(ctx, &awss3.PutObjectInput{Bucket: b, Key: &key, Body: strings.NewReader(key)}); err != nil {
				t.Fatal(err)
			}
		}
	}
	for size := int32(1); size < 9; size++ {
		var keys, groups []string
		pages := awss3.NewListObjectsV2Paginator(c, &awss3.ListObjectsV2Input{Bucket: b, Prefix: aws.String("t/data/"), Delimiter: aws.String("/"), MaxKeys: &size})
		for pages.HasMorePages() {
			p, err := pages.NextPage(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if len(p.Contents)+len(p.CommonPrefixes) > int(size) {
				t.Fatalf("page of %d has %d entries", size, len(p.Contents)+len(p.CommonPrefixes))
			}
			for _, o := range p.Contents {
				keys = append(keys, *o.Key)
			}
			for _, g := range p.CommonPrefixes {
				groups = append(groups, *g.Prefix)
			}
		}
		if len(keys) != 17 || len(groups) != 6+11 || !slices.IsSorted(keys) || !slices.IsSorted(groups) {
			t.Fatalf("page size %d: %d keys %d groups\n%v\n%v", size, len(keys), len(groups), keys, groups)
		}
	}
}

func TestAWSMultipart(t *testing.T) {
	url, _ := serve(t, nil)
	ctx, c, b, key := t.Context(), sdk(url, "secret"), aws.String("lake"), aws.String("big")
	data := make([]byte, 3<<20)
	_, _ = rand.Read(data)
	up, err := c.CreateMultipartUpload(ctx, &awss3.CreateMultipartUploadInput{Bucket: b, Key: key})
	if err != nil {
		t.Fatal(err)
	}
	var done types.CompletedMultipartUpload
	for i, chunk := range slices.Collect(slices.Chunk(data, 1<<20)) {
		n := aws.Int32(int32(i + 1))
		p, err := c.UploadPart(ctx, &awss3.UploadPartInput{Bucket: b, Key: key, UploadId: up.UploadId, PartNumber: n, Body: bytes.NewReader(chunk)})
		if err != nil {
			t.Fatal(err)
		}
		done.Parts = append(done.Parts, types.CompletedPart{ETag: p.ETag, PartNumber: n})
	}
	if _, err := c.HeadObject(ctx, &awss3.HeadObjectInput{Bucket: b, Key: key}); err == nil {
		t.Fatal("the object is visible before the upload is complete")
	}
	res, err := c.CompleteMultipartUpload(ctx, &awss3.CompleteMultipartUploadInput{Bucket: b, Key: key, UploadId: up.UploadId, MultipartUpload: &done})
	if err != nil || !strings.HasSuffix(*res.ETag, `-3"`) {
		t.Fatalf("%+v %v", res, err)
	}
	got, err := c.GetObject(ctx, &awss3.GetObjectInput{Bucket: b, Key: key})
	if err != nil {
		t.Fatal(err)
	}
	if body, _ := io.ReadAll(got.Body); !bytes.Equal(body, data) {
		t.Fatal("content differs")
	}
}

// send is a client without the manners of an SDK.
func send(t *testing.T, h http.Handler, method, target, body string, header ...string) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(method, target, strings.NewReader(body))
	for i := 0; i < len(header); i += 2 {
		r.Header.Set(header[i], header[i+1])
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

// The journal is JSON, which turns every byte that is not UTF-8 into the same
// character: after a restart such keys would be one object.
func TestKeysAreText(t *testing.T) {
	dir := t.TempDir()
	h := Handler{Store: open(t, dir)}
	const good = "/lake/%EF%BF%BD" // the character that JSON puts there
	if w := send(t, h, "PUT", good, "x", "Content-Type", "text/\xff"); w.Code != 200 {
		t.Fatal(w.Code, w.Body)
	}
	before := send(t, h, "GET", good, "").Header().Get("Content-Type")
	for method, target := range map[string]string{"PUT": "/lake/%FF", "DELETE": "/lake/caf%E9", "POST": "/lake/%FE?uploads"} {
		if w := send(t, h, method, target, "y"); w.Code != 400 || !strings.Contains(w.Body.String(), "<Code>InvalidArgument</Code>") {
			t.Errorf("%s %s: %d %s", method, target, w.Code, w.Body)
		}
	}
	_ = h.Store.Close()
	h.Store = open(t, dir)
	w := send(t, h, "GET", good, "")
	if w.Body.String() != "x" || w.Header().Get("Content-Type") != before || blobs(t, dir) != 1 {
		t.Errorf("after a restart: %q of type %q, before %q, %d blobs", w.Body, w.Header().Get("Content-Type"), before, blobs(t, dir))
	}
}

// A 500 would make the client try again.
func TestWrongToken(t *testing.T) {
	h := Handler{Store: open(t, t.TempDir())}
	if w := send(t, h, "GET", "/lake?list-type=2&continuation-token=!", ""); w.Code != 400 {
		t.Errorf("%d %s", w.Code, w.Body)
	}
}

// A body that does not match its checksum must not become an object.
func TestDamagedUpload(t *testing.T) {
	url, _ := serve(t, func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut {
				b, _ := io.ReadAll(r.Body)
				b[len(b)/2] ^= 1
				r.Body = io.NopCloser(bytes.NewReader(b))
			}
			h.ServeHTTP(w, r)
		})
	})
	c := sdk(url, "secret")
	if _, err := c.PutObject(t.Context(), &awss3.PutObjectInput{Bucket: aws.String("lake"), Key: aws.String("k"), Body: strings.NewReader("payload")}); code(err) != "BadDigest" {
		t.Fatalf("damaged upload: %v", err)
	}
	if _, err := c.HeadObject(t.Context(), &awss3.HeadObjectInput{Bucket: aws.String("lake"), Key: aws.String("k")}); err == nil {
		t.Fatal("damaged object is visible")
	}
}

// What a client says about its upload is true, or the upload is refused. What
// the store cannot check or keep is refused too.
func TestUploadIsWhatWasAnnounced(t *testing.T) {
	const (
		data    = "123456789"
		nvme    = "rosUhgp5mIg=" // of the 9 digits, 0xae8b14860a799888 in every list of CRCs
		sha1    = "98O8HYCOBHMq32eZZczDTKeuNEE="
		crc32   = "y/Q5Jg=="
		chunked = "9\r\n" + data + "\r\n0\r\n"
	)
	stream := func(size, trailer string) []string {
		return []string{"X-Amz-Content-Sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER", "X-Amz-Decoded-Content-Length", size, "X-Amz-Trailer", trailer}
	}
	h := Handler{Store: open(t, t.TempDir())}
	for name, c := range map[string]struct {
		body   string
		header []string
		want   error
	}{
		"checksums that match":                 {data, []string{"X-Amz-Checksum-Crc64nvme", nvme, "X-Amz-Checksum-Sha1", sha1, "X-Amz-Checksum-Type", "FULL_OBJECT"}, nil},
		"another crc64nvme":                    {"987654321", []string{"X-Amz-Checksum-Crc64nvme", nvme}, ErrBadDigest},
		"another sha1":                         {"987654321", []string{"X-Amz-Checksum-Sha1", sha1}, ErrBadDigest},
		"checksum of a kind that is not known": {data, []string{"X-Amz-Checksum-Xxhash64", nvme}, errNotImplemented},

		"chunks with a trailer":      {chunked + "x-amz-checksum-crc32:" + crc32 + "\r\nx-amz-trailer-signature:0\r\n\r\n", stream("9", "x-amz-checksum-crc32"), nil},
		"no line feed at the end":    {chunked + "x-amz-checksum-crc32:" + crc32, stream("9", "x-amz-checksum-crc32"), nil},
		"chunks without a checksum":  {chunked + "\r\n", []string{"X-Amz-Content-Sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"}, nil},
		"a trailer that is missing":  {chunked + "\r\n", stream("9", "x-amz-checksum-crc32"), ErrBadDigest},
		"a trailer nobody announced": {chunked + "x-amz-checksum-crc32:" + crc32 + "\r\n\r\n", stream("9", ""), errInvalidArgument},
		"a trailer of another kind":  {chunked + "\r\n", stream("9", "x-amz-checksum-xxhash64"), errNotImplemented},
		"fewer bytes":                {chunked + "\r\n", stream("10", ""), errInvalidArgument},
		"more bytes":                 {chunked + "\r\n", stream("8", ""), errInvalidArgument},
		"a size that is no number":   {chunked + "\r\n", stream("-9", ""), errInvalidArgument},
		"a line without an end":      {strings.Repeat("0", 1<<20), stream("9", ""), errInvalidArgument},
		"the same in the trailer":    {chunked + strings.Repeat("x", 1<<20), stream("9", ""), errInvalidArgument},

		"framing only": {chunked, append(stream("9", ""), "Content-Encoding", "aws-chunked"), nil},
		"gzip":         {chunked, append(stream("9", ""), "Content-Encoding", "gzip, aws-chunked"), errNotImplemented},
		"metadata":     {data, []string{"X-Amz-Meta-Owner", "me"}, errNotImplemented},
		"encryption":   {data, []string{"X-Amz-Server-Side-Encryption", "AES256"}, errNotImplemented},
		"a lock":       {data, []string{"X-Amz-Object-Lock-Mode", "COMPLIANCE"}, errNotImplemented},
		"no effect":    {data, []string{"X-Amz-Acl", "private", "X-Amz-Storage-Class", "STANDARD"}, nil},
	} {
		w := send(t, h, "PUT", "/lake/k", c.body, c.header...)
		if c.want != nil {
			if w.Code != statusOf[c.want] || !strings.Contains(w.Body.String(), "<Code>"+c.want.Error()+"</Code>") {
				t.Errorf("%s: %d %s", name, w.Code, w.Body)
			}
			if _, err := h.Store.Stat("lake", "k"); err == nil {
				t.Errorf("%s: refused and stored", name)
			}
			continue
		}
		if w.Code != 200 || content(t, h.Store, "k") != data {
			t.Errorf("%s: %d %s", name, w.Code, w.Body)
		}
		if err := h.Store.Delete("lake", "k", Condition{}); err != nil {
			t.Fatal(err)
		}
	}
	id, err := h.Store.CreateUpload("lake", "k", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, x := range [][]string{
		{"PUT", "&partNumber=1", "X-Amz-Copy-Source", "/lake/other"},
		{"POST", "", "X-Amz-Checksum-Crc64nvme", nvme},
	} {
		if w := send(t, h, x[0], "/lake/k?uploadId="+id+x[1], "", x[2:]...); w.Code != 501 {
			t.Errorf("%v: %d %s", x, w.Code, w.Body)
		}
	}
}

// A store that lost bytes says so, to the client as long as it can and always
// in the log.
func TestDamagedObject(t *testing.T) {
	var said bytes.Buffer
	before, output, flags := slog.Default(), log.Writer(), log.Flags()
	slog.SetDefault(slog.New(slog.NewTextHandler(&said, nil))) // also changes package log
	t.Cleanup(func() { slog.SetDefault(before); log.SetOutput(output); log.SetFlags(flags) })
	s := open(t, t.TempDir())
	file := s.blobPath(put(t, s, "k", "0123456789").Blobs[0].ID)
	put(t, s, "empty", "")

	if w := send(t, Handler{Store: s}, "GET", "/lake/empty", ""); w.Code != 200 || said.Len() > 0 {
		t.Errorf("an empty object: %d %s, log %q", w.Code, w.Body, &said)
	}
	if err := os.Truncate(file, 4); err != nil {
		t.Fatal(err)
	}
	if w := send(t, Handler{Store: s}, "GET", "/lake/k", ""); w.Body.String() != "0123" || !strings.Contains(said.String(), "path=/lake/k") {
		t.Errorf("a short blob: %q, log %q", w.Body, &said)
	}
	said.Reset()
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	if w := send(t, Handler{Store: s}, "GET", "/lake/k", ""); w.Code != 500 || !strings.Contains(said.String(), "path=/lake/k") {
		t.Errorf("a missing blob: %d, log %q", w.Code, &said)
	}
}

func client(t *testing.T, wrap func(http.Handler) http.Handler) *s3.Client {
	url, cred := serve(t, wrap)
	return &s3.Client{Endpoint: url, HTTP: &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 16}}, Credentials: cred}
}

// Many clients increment one object with compare and swap. A lost update
// would make the counter smaller than the number of successful writes.
func TestCompareAndSwap(t *testing.T) {
	c, ctx := client(t, nil), t.Context()
	if _, err := c.Put(ctx, "lake", "counter", []byte("0"), s3.Condition{Absent: true}); err != nil {
		t.Fatal(err)
	}
	const writers, each = 8, 20
	var conflicts atomic.Int64
	var wg sync.WaitGroup
	for range writers {
		wg.Go(func() {
			for done := 0; done < each; {
				b, info, err := c.Get(ctx, "lake", "counter")
				if err != nil {
					t.Error(err)
					return
				}
				n, _ := strconv.Atoi(string(b))
				switch _, err = c.Put(ctx, "lake", "counter", []byte(strconv.Itoa(n+1)), s3.Condition{ETag: info.ETag}); {
				case err == nil:
					done++
				case errors.Is(err, s3.ErrPrecondition):
					conflicts.Add(1)
				default:
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	b, _, _ := c.Get(ctx, "lake", "counter")
	if string(b) != strconv.Itoa(writers*each) {
		t.Fatalf("counter = %s, want %d", b, writers*each)
	}
	if conflicts.Load() == 0 {
		t.Fatal("no conflict happened, the test proves nothing")
	}
}

// The network fails on every third request, sometimes after the server already
// did the work. The client must still deliver the right bytes.
func TestClientRetries(t *testing.T) {
	var n atomic.Int64
	c := client(t, func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch n.Add(1) % 6 {
			case 0:
				w.WriteHeader(http.StatusServiceUnavailable)
			case 3:
				h.ServeHTTP(httptest.NewRecorder(), r)
				conn, _, _ := w.(http.Hijacker).Hijack()
				_ = conn.(*net.TCPConn).SetLinger(0)
				_ = conn.Close()
			default:
				h.ServeHTTP(w, r)
			}
		})
	})
	ctx := t.Context()
	data := make([]byte, 20<<20+123)
	_, _ = rand.Read(data)
	for i := range 6 {
		key := fmt.Sprint("dir/", i)
		up := c.Create(ctx, "lake", key)
		if _, err := io.Copy(up, bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
		if err := up.Close(); err != nil {
			t.Fatal(err)
		}
		got, _, err := c.Get(ctx, "lake", key)
		if err != nil || !bytes.Equal(got, data) {
			t.Fatalf("round %d: %v", i, err)
		}
		if b, err := c.GetRange(ctx, "lake", key, 8<<20-3, 9); err != nil || !bytes.Equal(b, data[8<<20-3:8<<20+6]) {
			t.Fatalf("range across parts: %v", err)
		}
	}
	var keys []string
	for o, err := range c.List(ctx, "lake", "dir/", "") {
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, o.Key)
	}
	if len(keys) != 6 {
		t.Fatal(keys)
	}
	if err := c.Delete(ctx, "lake", "missing"); err != nil {
		t.Fatal(err)
	}
}
