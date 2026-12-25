package objectstore

import (
	"bufio"
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"hash/crc64"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/objectstore/s3"
)

// Handler speaks the S3 REST protocol, path style. Requests this subset does
// not know get NotImplemented, never a silent success.
//
// With credentials, a request must carry an AWS signature version 4 made with
// them, in the Authorization header, or it gets 403. Without credentials the
// header is ignored and everyone may do everything, which is the setup of the
// browser, where only pods of the same tab can connect.
type Handler struct {
	Store       *Store
	Credentials s3.Credentials // zero: no authentication
}

const (
	xmlns   = "http://s3.amazonaws.com/doc/2006-03-01/"
	isoTime = "2006-01-02T15:04:05.000Z"
	maxKeys = 1000
)

var statusOf = map[error]int{
	ErrNoSuchBucket: 404, ErrNoSuchKey: 404, ErrNoSuchUpload: 404, ErrBucketNotEmpty: 409, ErrPrecondition: 412,
	ErrInvalidPart: 400, ErrInvalidBucket: 400, ErrBadDigest: 400, s3.ErrSignature: 403,
	errNotImplemented: 501, errInvalidArgument: 400, errMalformedXML: 400,
}

var (
	errNotImplemented  = errors.New("NotImplemented")
	errInvalidArgument = errors.New("InvalidArgument")
	errMalformedXML    = errors.New("MalformedXML")
)

type errorBody struct {
	XMLName  xml.Name `xml:"Error"`
	Code     string
	Message  string
	Resource string
}

func fail(w http.ResponseWriter, r *http.Request, err error) {
	body := errorBody{Code: "InternalError", Message: err.Error(), Resource: r.URL.Path}
	status := http.StatusInternalServerError
	for known, code := range statusOf {
		if errors.Is(err, known) {
			body.Code, status = known.Error(), code
		}
	}
	if status == http.StatusInternalServerError {
		if r.Context().Err() != nil {
			return // the client left
		}
		slog.ErrorContext(r.Context(), "request failed", "method", r.Method, "path", r.URL.Path, "err", err)
	}
	reply(w, status, body)
}

func reply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, xml.Header)
	_ = xml.NewEncoder(w).Encode(v)
}

func (h Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if err := h.Credentials.Verify(r, time.Now()); err != nil {
		fail(w, r, err)
		return
	}
	// Keys may hold "//" or "..", which a ServeMux would redirect.
	bucketName, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	q := r.URL.Query()
	// The name of the span: with the key there would be one name per object.
	if r.Pattern = r.Method + " /{bucket}"; key != "" {
		r.Pattern += "/{key}"
	}
	var err error
	switch {
	case bucketName == "" && r.Method == http.MethodGet:
		h.listBuckets(w)
	case bucketName == "":
		err = errNotImplemented
	case key == "":
		err = h.bucket(w, r, bucketName, q)
	default:
		err = h.object(w, r, bucketName, key, q)
	}
	if err != nil {
		fail(w, r, err)
	}
}

// only fails when the query has a parameter outside the list, because it
// would change the meaning of the request.
func only(q url.Values, allowed ...string) error {
next:
	for k := range q {
		if k == "x-id" || strings.HasPrefix(k, "X-Amz-") {
			continue // added by AWS SDKs, says nothing new
		}
		for _, a := range allowed {
			if k == a {
				continue next
			}
		}
		return fmt.Errorf("%w: query parameter %s", errNotImplemented, k)
	}
	return nil
}

func (h Handler) listBuckets(w http.ResponseWriter) {
	type entry struct{ Name, CreationDate string }
	var body struct {
		XMLName xml.Name `xml:"ListAllMyBucketsResult"`
		NS      string   `xml:"xmlns,attr"`
		Buckets []entry  `xml:"Buckets>Bucket"`
	}
	body.NS = xmlns
	for _, name := range h.Store.Buckets() {
		body.Buckets = append(body.Buckets, entry{name, time.Unix(0, 0).UTC().Format(isoTime)})
	}
	reply(w, http.StatusOK, body)
}

func (h Handler) bucket(w http.ResponseWriter, r *http.Request, name string, q url.Values) error {
	switch {
	case r.Method == http.MethodPost && q.Has("delete"):
		return h.deleteMany(w, r, name)
	case r.Method == http.MethodGet && q.Has("location"):
		if _, err := h.Store.List(name, "", "", "", "", 0); err != nil {
			return err
		}
		reply(w, http.StatusOK, struct {
			XMLName xml.Name `xml:"LocationConstraint"`
			NS      string   `xml:"xmlns,attr"`
		}{NS: xmlns})
		return nil
	case r.Method == http.MethodGet && q.Get("list-type") == "2":
		return h.list(w, name, q)
	}
	if err := only(q); err != nil {
		return err
	}
	var err error
	switch r.Method {
	case http.MethodPut:
		err = h.Store.CreateBucket(name)
	case http.MethodDelete:
		if err = h.Store.DeleteBucket(name); err == nil {
			w.WriteHeader(http.StatusNoContent)
		}
	case http.MethodHead:
		_, err = h.Store.List(name, "", "", "", "", 0)
	default:
		err = errNotImplemented
	}
	return err
}

type listedObject struct {
	Key, LastModified, ETag string
	Size                    int64
	StorageClass            string
}

func (h Handler) list(w http.ResponseWriter, name string, q url.Values) error {
	if err := only(q, "list-type", "prefix", "delimiter", "start-after", "continuation-token", "max-keys", "encoding-type", "fetch-owner"); err != nil {
		return err
	}
	limit := maxKeys
	if v := q.Get("max-keys"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return errInvalidArgument
		}
		limit = min(n, maxKeys)
	}
	page, err := h.Store.List(name, q.Get("prefix"), q.Get("delimiter"), q.Get("start-after"), q.Get("continuation-token"), limit)
	if err != nil {
		return err
	}
	enc := func(s string) string { return s }
	if q.Get("encoding-type") == "url" {
		enc = func(s string) string { return s3.Escape(s, true) }
	}
	type prefix struct{ Prefix string }
	body := struct {
		XMLName               xml.Name `xml:"ListBucketResult"`
		NS                    string   `xml:"xmlns,attr"`
		Name, Prefix          string
		Delimiter             string `xml:",omitempty"`
		EncodingType          string `xml:",omitempty"`
		StartAfter            string `xml:",omitempty"`
		KeyCount, MaxKeys     int
		IsTruncated           bool
		ContinuationToken     string `xml:",omitempty"`
		NextContinuationToken string `xml:",omitempty"`
		Contents              []listedObject
		CommonPrefixes        []prefix
	}{NS: xmlns, Name: name, Prefix: enc(q.Get("prefix")), Delimiter: enc(q.Get("delimiter")), EncodingType: q.Get("encoding-type"), StartAfter: enc(q.Get("start-after")),
		KeyCount: len(page.Objects) + len(page.Prefixes), MaxKeys: limit, IsTruncated: page.Next != "",
		ContinuationToken: q.Get("continuation-token"), NextContinuationToken: page.Next}
	for _, o := range page.Objects {
		body.Contents = append(body.Contents, listedObject{enc(o.Key), time.UnixMilli(o.Modified).UTC().Format(isoTime), quote(o.ETag), o.Size, "STANDARD"})
	}
	for _, p := range page.Prefixes {
		body.CommonPrefixes = append(body.CommonPrefixes, prefix{enc(p)})
	}
	reply(w, http.StatusOK, body)
	return nil
}

func (h Handler) deleteMany(w http.ResponseWriter, r *http.Request, name string) error {
	var in struct {
		Quiet  bool
		Object []struct{ Key, ETag, VersionId string }
	}
	if err := readXML(r, &in); err != nil {
		return err
	}
	type deleted struct{ Key string }
	type failed struct{ Key, Code, Message string }
	var out struct {
		XMLName xml.Name `xml:"DeleteResult"`
		NS      string   `xml:"xmlns,attr"`
		Deleted []deleted
		Error   []failed
	}
	out.NS = xmlns
	for _, o := range in.Object {
		if err := h.Store.Delete(name, o.Key, Condition{ETag: unquote(o.ETag)}); err != nil {
			out.Error = append(out.Error, failed{o.Key, err.Error(), err.Error()})
		} else if !in.Quiet {
			out.Deleted = append(out.Deleted, deleted{o.Key})
		}
	}
	reply(w, http.StatusOK, out)
	return nil
}

func (h Handler) object(w http.ResponseWriter, r *http.Request, bucketName, key string, q url.Values) error {
	if r.Method == http.MethodPut || r.Method == http.MethodPost {
		if err := storable(r.Header); err != nil {
			return err
		}
	}
	id := q.Get("uploadId")
	switch {
	case r.Method == http.MethodPost && q.Has("uploads"):
		id, err := h.Store.CreateUpload(bucketName, key, r.Header.Get("Content-Type"))
		if err != nil {
			return err
		}
		reply(w, http.StatusOK, struct {
			XMLName               xml.Name `xml:"InitiateMultipartUploadResult"`
			NS                    string   `xml:"xmlns,attr"`
			Bucket, Key, UploadId string
		}{NS: xmlns, Bucket: bucketName, Key: key, UploadId: id})
		return nil
	case id != "":
		if err := only(q, "uploadId", "partNumber", "max-parts", "part-number-marker"); err != nil {
			return err
		}
		return h.multipart(w, r, bucketName, key, id, q)
	}
	if err := only(q); err != nil {
		return err
	}
	switch r.Method {
	case http.MethodGet, http.MethodHead:
		return h.get(w, r, bucketName, key)
	case http.MethodPut:
		cond, err := condition(r)
		if err != nil {
			return err
		}
		body, err := verifiedBody(r)
		if err != nil {
			return err
		}
		o, err := h.Store.Put(r.Context(), bucketName, key, r.Header.Get("Content-Type"), body, cond)
		if err != nil {
			return err
		}
		w.Header().Set("ETag", quote(o.ETag))
		return nil
	case http.MethodDelete:
		if err := h.Store.Delete(bucketName, key, Condition{ETag: unquote(r.Header.Get("If-Match"))}); err != nil {
			return err
		}
		w.WriteHeader(http.StatusNoContent)
		return nil
	}
	return errNotImplemented
}

// storable refuses what this store would forget, when that changes what a client
// reads later or a promise that it asked for.
func storable(h http.Header) error {
	if h.Get("X-Amz-Copy-Source") != "" {
		return fmt.Errorf("%w: CopyObject", errNotImplemented)
	}
	for name := range h {
		for _, prefix := range []string{"X-Amz-Meta-", "X-Amz-Object-Lock-", "X-Amz-Server-Side-Encryption", "X-Amz-Tagging", "X-Amz-Write-Offset-Bytes"} {
			if strings.HasPrefix(name, prefix) {
				return fmt.Errorf("%w: header %s", errNotImplemented, name)
			}
		}
	}
	for encoding := range strings.SplitSeq(strings.Join(h.Values("Content-Encoding"), ","), ",") {
		// aws-chunked is only for the way here, see verifiedBody.
		if encoding = strings.TrimSpace(encoding); encoding != "" && encoding != "aws-chunked" {
			return fmt.Errorf("%w: Content-Encoding %s", errNotImplemented, encoding)
		}
	}
	return nil
}

func (h Handler) get(w http.ResponseWriter, r *http.Request, bucketName, key string) error {
	o, body, err := h.Store.Get(bucketName, key)
	if err != nil {
		return err
	}
	defer func() { _ = body.Close() }()
	// Nothing is read here, but the file is opened while 500 is still possible.
	if _, err := body.Read(nil); err != nil && err != io.EOF {
		return err
	}
	head := w.Header()
	head.Set("ETag", quote(o.ETag))
	head.Set("Content-Type", o.Type)
	if o.Type == "" {
		head.Set("Content-Type", "binary/octet-stream")
	}
	// ServeContent implements Range, If-Match, If-None-Match and HEAD.
	content := &watched{ReadSeeker: body}
	http.ServeContent(w, r, "", time.UnixMilli(o.Modified), content)
	if content.err != nil {
		slog.ErrorContext(r.Context(), "the object was cut short", "path", r.URL.Path, "err", content.err)
	}
	return nil
}

// watched keeps the error of a Read, which ServeContent does not report.
type watched struct {
	io.ReadSeeker
	err error
}

func (c *watched) Read(p []byte) (int, error) {
	n, err := c.ReadSeeker.Read(p)
	if err != nil && err != io.EOF {
		c.err = err
	}
	return n, err
}

func (h Handler) multipart(w http.ResponseWriter, r *http.Request, bucketName, key, id string, q url.Values) error {
	switch r.Method {
	case http.MethodPut:
		n, err := strconv.Atoi(q.Get("partNumber"))
		if err != nil || n < 1 || n > 10000 {
			return errInvalidArgument
		}
		body, err := verifiedBody(r)
		if err != nil {
			return err
		}
		etag, err := h.Store.PutPart(r.Context(), bucketName, key, id, n, body)
		if err != nil {
			return err
		}
		w.Header().Set("ETag", quote(etag))
		return nil
	case http.MethodDelete:
		if err := h.Store.AbortUpload(bucketName, key, id); err != nil {
			return err
		}
		w.WriteHeader(http.StatusNoContent)
		return nil
	case http.MethodGet:
		parts, err := h.Store.Parts(bucketName, key, id)
		if err != nil {
			return err
		}
		type item struct {
			PartNumber int
			ETag       string
			Size       int64
		}
		var out struct {
			XMLName               xml.Name `xml:"ListPartsResult"`
			NS                    string   `xml:"xmlns,attr"`
			Bucket, Key, UploadId string
			IsTruncated           bool
			Part                  []item
		}
		out.NS, out.Bucket, out.Key, out.UploadId = xmlns, bucketName, key, id
		for _, p := range parts {
			out.Part = append(out.Part, item{p.Number, quote(p.ETag), p.Blob.Size})
		}
		reply(w, http.StatusOK, out)
		return nil
	case http.MethodPost:
		cond, err := condition(r)
		if err != nil {
			return err
		}
		for name := range r.Header {
			if isChecksum(name) {
				// It is not about this body, it is about the object.
				return fmt.Errorf("%w: %s of a whole upload", errNotImplemented, name)
			}
		}
		var in struct {
			Part []struct {
				PartNumber int
				ETag       string
			}
		}
		if err := readXML(r, &in); err != nil {
			return err
		}
		chosen := make([]part, len(in.Part))
		for i, p := range in.Part {
			chosen[i] = part{Number: p.PartNumber, ETag: unquote(p.ETag)}
		}
		o, err := h.Store.CompleteUpload(bucketName, key, id, chosen, cond)
		if err != nil {
			return err
		}
		reply(w, http.StatusOK, struct {
			XMLName                     xml.Name `xml:"CompleteMultipartUploadResult"`
			NS                          string   `xml:"xmlns,attr"`
			Location, Bucket, Key, ETag string
		}{NS: xmlns, Location: r.URL.Path, Bucket: bucketName, Key: key, ETag: quote(o.ETag)})
		return nil
	}
	return errNotImplemented
}

func quote(etag string) string   { return `"` + etag + `"` }
func unquote(etag string) string { return strings.Trim(etag, `"`) }

func condition(r *http.Request) (c Condition, err error) {
	c.ETag = unquote(r.Header.Get("If-Match"))
	switch v := r.Header.Get("If-None-Match"); v {
	case "":
	case "*":
		c.Absent = true
	default:
		// The same limit as AWS: PUT accepts only the asterisk.
		err = fmt.Errorf("%w: If-None-Match with an ETag", errNotImplemented)
	}
	return c, err
}

func readXML(r *http.Request, v any) error {
	body, err := verifiedBody(r)
	if err != nil {
		return err
	}
	b, err := io.ReadAll(io.LimitReader(body, 4<<20))
	if err != nil {
		return err
	}
	if err := xml.Unmarshal(b, v); err != nil {
		return fmt.Errorf("%w: %w", errMalformedXML, err)
	}
	return nil
}

// isChecksum tells the headers that carry a checksum from those about one.
func isChecksum(name string) bool {
	switch name {
	case "X-Amz-Checksum-Algorithm", "X-Amz-Checksum-Mode", "X-Amz-Checksum-Type":
		return false
	}
	return strings.HasPrefix(name, "X-Amz-Checksum-")
}

// verifiedBody returns the payload without transport framing. Its last Read
// fails with BadDigest when a checksum announced by the client does not match
// or did not arrive, so a damaged upload never becomes an object.
func verifiedBody(r *http.Request) (io.Reader, error) {
	v := &verifier{r: r.Body, size: r.ContentLength, want: map[string][]byte{}, sums: map[string]hash.Hash{}}
	declared := r.Header.Get("X-Amz-Content-Sha256")
	if strings.HasPrefix(declared, "STREAMING-") {
		v.r = &awsChunked{r: bufio.NewReaderSize(r.Body, 64<<10), trailer: v.expect}
		v.size = -1
		if s := r.Header.Get("X-Amz-Decoded-Content-Length"); s != "" {
			n, err := strconv.ParseInt(s, 10, 64)
			if err != nil || n < 0 {
				return nil, errInvalidArgument
			}
			v.size = n
		}
		for name := range strings.SplitSeq(r.Header.Get("X-Amz-Trailer"), ",") {
			if name = strings.TrimSpace(name); name != "" {
				if err := v.track(name); err != nil {
					return nil, err
				}
			}
		}
	} else if len(declared) == 2*sha256.Size {
		v.sums["sha256"] = sha256.New()
		b, err := hex.DecodeString(declared)
		if err != nil {
			return nil, errInvalidArgument
		}
		v.want["sha256"] = b
	}
	for name := range r.Header {
		if value := r.Header.Get(name); value != "" && (isChecksum(name) || name == "Content-Md5") {
			if err := v.track(name); err != nil {
				return nil, err
			}
			if err := v.expect(name, value); err != nil {
				return nil, err
			}
		}
	}
	return v, nil
}

type verifier struct {
	r    io.Reader
	size int64 // as announced, -1 when it was not
	got  int64
	want map[string][]byte
	sums map[string]hash.Hash
}

func (v *verifier) track(name string) error {
	var h hash.Hash
	switch name = strings.ToLower(name); name {
	case "content-md5":
		h = md5.New()
	case "x-amz-checksum-crc32":
		h = crc32.NewIEEE()
	case "x-amz-checksum-crc32c":
		h = crc32.New(crc32.MakeTable(crc32.Castagnoli))
	case "x-amz-checksum-crc64nvme":
		h = crc64.New(crc64.MakeTable(0x9a6c9329ac4bc9b5))
	case "x-amz-checksum-sha1":
		h = sha1.New()
	case "x-amz-checksum-sha256":
		h = sha256.New()
	default:
		return fmt.Errorf("%w: %s", errNotImplemented, name)
	}
	v.sums[name] = h
	return nil
}

func (v *verifier) expect(name, value string) error {
	name = strings.ToLower(name)
	b, err := base64.StdEncoding.DecodeString(strings.TrimSpace(value))
	if err != nil || v.sums[name] == nil {
		return errInvalidArgument
	}
	v.want[name] = b
	return nil
}

func (v *verifier) Read(p []byte) (int, error) {
	n, err := v.r.Read(p)
	for _, h := range v.sums {
		h.Write(p[:n])
	}
	v.got += int64(n)
	if err != io.EOF {
		return n, err
	}
	if v.size >= 0 && v.got != v.size {
		return n, fmt.Errorf("%w: the body has %d bytes instead of %d", errInvalidArgument, v.got, v.size)
	}
	for name, h := range v.sums {
		if subtle.ConstantTimeCompare(v.want[name], h.Sum(nil)) == 0 {
			return n, fmt.Errorf("%w: %s", ErrBadDigest, name)
		}
	}
	return n, io.EOF
}

// awsChunked decodes the aws-chunked encoding, which AWS SDKs use to send a
// checksum after the body: "<hex size>[;chunk-signature=...]\r\n<data>\r\n",
// ended by a chunk of size 0 and trailer lines. The signature of each chunk is
// not checked: the headers are signed, and they say which checksum covers the
// bytes. A client that sends none, as with STREAMING-AWS4-HMAC-SHA256-PAYLOAD,
// has only its connection to protect them.
type awsChunked struct {
	r       *bufio.Reader
	left    int64
	started bool
	done    bool
	trailer func(name, value string) error
}

// line reads up to a line feed. It has to fit in the buffer, or a body without
// one would end up in memory.
func (c *awsChunked) line() (string, error) {
	s, err := c.r.ReadSlice('\n')
	if err == bufio.ErrBufferFull {
		err = fmt.Errorf("%w: line of a chunk", errInvalidArgument)
	}
	return strings.TrimRight(string(s), "\r\n"), err
}

// early is for a body that ends where it may not.
func early(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

func (c *awsChunked) Read(p []byte) (int, error) {
	if c.done {
		return 0, io.EOF
	}
	if c.left == 0 {
		if c.started {
			if _, err := c.line(); err != nil {
				return 0, early(err)
			}
		}
		c.started = true
		head, err := c.line()
		if err != nil {
			return 0, early(err)
		}
		size, _, _ := strings.Cut(head, ";")
		if c.left, err = strconv.ParseInt(size, 16, 64); err != nil || c.left < 0 {
			return 0, fmt.Errorf("%w: chunk size", errInvalidArgument)
		}
		if c.left == 0 {
			c.done = true
			for {
				s, err := c.line()
				if name, value, ok := strings.Cut(s, ":"); ok {
					if err := c.trailer(name, value); err != nil && !strings.HasPrefix(name, "x-amz-trailer") {
						return 0, err
					}
				}
				if err != nil {
					return 0, err // io.EOF when all is well
				}
			}
		}
	}
	n, err := c.r.Read(p[:min(int64(len(p)), c.left)])
	c.left -= int64(n)
	return n, early(err)
}
