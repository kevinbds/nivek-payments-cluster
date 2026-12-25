// Package s3 is a small client for the part of the S3 protocol this project
// needs, and the signature shared by that client and by the server.
package s3

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

// Credentials of AWS Signature Version 4. The zero value means anonymous.
type Credentials struct{ AccessKey, SecretKey, Region string }

// Values of X-Amz-Content-Sha256 that are not the hash of the body.
const (
	UnsignedPayload = "UNSIGNED-PAYLOAD"
	amzDate         = "20060102T150405Z"
	algorithm       = "AWS4-HMAC-SHA256"
	maxSkew         = 15 * time.Minute
	headerSHA256    = "X-Amz-Content-Sha256"
	headerDate      = "X-Amz-Date"
	serviceName     = "s3"
)

// ErrSignature means the request was not signed with our secret.
var ErrSignature = errors.New("SignatureDoesNotMatch")

// Sign adds the Authorization header. payloadHash is the hex SHA-256 of the
// body or UnsignedPayload.
func (c Credentials) Sign(r *http.Request, payloadHash string, now time.Time) {
	r.Header.Set(headerSHA256, payloadHash)
	if c.AccessKey == "" {
		return
	}
	r.Header.Set(headerDate, now.UTC().Format(amzDate))
	signed := []string{"host"}
	for k := range r.Header {
		if k = strings.ToLower(k); strings.HasPrefix(k, "x-amz-") || k == "content-type" || k == "range" || strings.HasPrefix(k, "if-") {
			signed = append(signed, k)
		}
	}
	slices.Sort(signed)
	scope := now.UTC().Format("20060102") + "/" + c.Region + "/" + serviceName + "/aws4_request"
	r.Header.Set("Authorization", fmt.Sprintf("%s Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		algorithm, c.AccessKey, scope, strings.Join(signed, ";"), c.signature(r, signed, scope, r.Header.Get(headerDate))))
}

// Verify checks the Authorization header of a request received by a server.
// Credentials with only one of the keys accept nobody.
func (c Credentials) Verify(r *http.Request, now time.Time) error {
	if c.AccessKey == "" && c.SecretKey == "" {
		return nil
	}
	if c.AccessKey == "" || c.SecretKey == "" {
		return ErrSignature
	}
	rest, ok := strings.CutPrefix(r.Header.Get("Authorization"), algorithm)
	if !ok {
		return ErrSignature
	}
	fields := map[string]string{}
	for _, f := range strings.Split(rest, ",") {
		k, v, _ := strings.Cut(strings.TrimSpace(f), "=")
		fields[k] = v
	}
	key, scope, _ := strings.Cut(fields["Credential"], "/")
	date := r.Header.Get(headerDate)
	at, err := time.Parse(amzDate, date)
	if err != nil || now.Sub(at).Abs() > maxSkew || !strings.HasPrefix(scope, date[:8]+"/") || strings.Count(scope, "/") != 3 {
		return ErrSignature
	}
	signed := strings.Split(fields["SignedHeaders"], ";")
	if key != c.AccessKey || !slices.Contains(signed, "host") ||
		!hmac.Equal([]byte(fields["Signature"]), []byte(c.signature(r, signed, scope, date))) {
		return ErrSignature
	}
	return nil
}

func (c Credentials) signature(r *http.Request, signed []string, scope, date string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s\n%s\n%s\n", r.Method, Escape(r.URL.Path, true), canonicalQuery(r.URL.Query()))
	for _, k := range signed {
		v := strings.Join(r.Header.Values(k), ",")
		switch k {
		case "host":
			v = r.Host
			if v == "" {
				v = r.URL.Host
			}
		case "content-length":
			v = fmt.Sprint(r.ContentLength)
		}
		fmt.Fprintf(&b, "%s:%s\n", k, strings.Join(strings.Fields(v), " "))
	}
	fmt.Fprintf(&b, "\n%s\n%s", strings.Join(signed, ";"), r.Header.Get(headerSHA256))
	sum := sha256.Sum256([]byte(b.String()))
	text := algorithm + "\n" + date + "\n" + scope + "\n" + hex.EncodeToString(sum[:])
	key := []byte("AWS4" + c.SecretKey)
	for _, part := range strings.Split(scope, "/") {
		key = mac(key, part)
	}
	return hex.EncodeToString(mac(key, text))
}

func mac(key []byte, text string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(text))
	return h.Sum(nil)
}

func canonicalQuery(q url.Values) string {
	var pairs []string
	for k, values := range q {
		for _, v := range values {
			pairs = append(pairs, Escape(k, false)+"="+Escape(v, false))
		}
	}
	slices.Sort(pairs)
	return strings.Join(pairs, "&")
}

// Escape encodes everything except the unreserved characters of RFC 3986,
// which is stricter than package net/url.
func Escape(s string, keepSlash bool) string {
	var b strings.Builder
	for i := range len(s) {
		switch c := s[i]; {
		case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9', c == '-', c == '_', c == '.', c == '~', c == '/' && keepSlash:
			b.WriteByte(c)
		default:
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}
