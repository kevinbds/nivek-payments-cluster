package objectstore

import (
	"context"
	"crypto/md5"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// Object is the metadata of one stored version. It never changes: replacing an
// object creates another one.
type Object struct {
	Key      string `json:"k"`
	Size     int64  `json:"n"`
	ETag     string `json:"e"`
	Modified int64  `json:"t"` // Unix milliseconds
	Type     string `json:"ct,omitempty"`
	Blobs    []blob `json:"bl,omitempty"`
}

// blob is one immutable file. An object uploaded in parts keeps one per part,
// so finishing a large upload copies nothing.
type blob struct {
	ID   string `json:"i"`
	Size int64  `json:"n"`
}

type upload struct {
	ID      string `json:"i"`
	Bucket  string `json:"b"`
	Key     string `json:"k"`
	Type    string `json:"ct,omitempty"`
	Started int64  `json:"t"`
	parts   map[int]part
}

// uploadTTL is how long the parts of an abandoned upload are kept.
const uploadTTL = 7 * 24 * time.Hour

type part struct {
	Number int    `json:"p"`
	ETag   string `json:"e"`
	Blob   blob   `json:"bl"`
}

type bucket struct {
	objects map[string]*Object
	keys    []string // sorted
}

// Errors that S3 clients tell apart by code.
var (
	ErrNoSuchBucket   = errors.New("NoSuchBucket")
	ErrNoSuchKey      = errors.New("NoSuchKey")
	ErrNoSuchUpload   = errors.New("NoSuchUpload")
	ErrBucketNotEmpty = errors.New("BucketNotEmpty")
	ErrPrecondition   = errors.New("PreconditionFailed")
	ErrInvalidPart    = errors.New("InvalidPart")
	ErrInvalidBucket  = errors.New("InvalidBucketName")
	ErrBadDigest      = errors.New("BadDigest")
)

// Store keeps objects in a directory:
//
//	index.log   the journal: which objects exist and which blobs they use
//	blobs/<id>  the bytes
//
// A blob is written and fsynced before the journal names it, so a crash leaves
// at most blobs that nobody names, removed by the next Open. One process owns
// the directory, and a second one cannot open it.
type Store struct {
	dir  string
	lock io.Closer

	// commit orders writers: check the condition, append to the journal, apply.
	// Readers never wait for it.
	commit  sync.Mutex
	journal *journal
	garbage int // journal records that no longer matter

	mu      sync.RWMutex
	buckets map[string]*bucket
	uploads map[string]*upload
	pins    map[string]int  // blobs being read
	doomed  map[string]bool // blobs to remove when the last reader leaves
}

// Open recovers the state left by the previous process.
func Open(dir string) (_ *Store, err error) {
	if err := os.MkdirAll(filepath.Join(dir, "blobs"), 0o755); err != nil {
		return nil, err
	}
	lock, err := lockDir(dir)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = lock.Close()
		}
	}()
	s := &Store{dir: dir, lock: lock, buckets: map[string]*bucket{}, uploads: map[string]*upload{}, pins: map[string]int{}, doomed: map[string]bool{}}
	records := 0
	j, err := openJournal(filepath.Join(dir, "index.log"), func(rec record) error {
		records++
		s.apply(rec)
		return nil
	})
	if err != nil {
		return nil, err
	}
	s.journal = j
	// From here on, files that no record names are removed.
	if err = s.checkForgotten(records); err == nil {
		err = j.trim()
	}
	if err != nil {
		_ = j.close()
		return nil, err
	}
	s.garbage = records - s.countLive()
	if err := errors.Join(s.expireUploads(), s.compact(), s.sweep()); err != nil {
		_ = j.close()
		return nil, err
	}
	return s, nil
}

// checkForgotten refuses blobs without any record. The record of the bucket is
// durable before its first blob, so no crash leaves that: the journal is gone,
// and removing the blobs would finish the damage.
func (s *Store) checkForgotten(records int) error {
	files, err := os.ReadDir(filepath.Join(s.dir, "blobs"))
	if err != nil || records > 0 || len(files) == 0 {
		return err
	}
	return fmt.Errorf("%w: index.log has no records, but blobs has %d files. Nothing was changed: restore index.log, or empty %s to start again",
		errCorrupt, len(files), s.dir)
}

// Close stops accepting writes.
func (s *Store) Close() error {
	s.commit.Lock()
	defer s.commit.Unlock()
	s.journal.broken = os.ErrClosed
	return errors.Join(s.journal.close(), s.lock.Close())
}

// apply changes the state in memory. It returns blobs that lost their owner.
func (s *Store) apply(rec record) []blob {
	b := s.buckets[rec.Bucket]
	switch {
	case rec.MakeBucket:
		if b == nil {
			s.buckets[rec.Bucket] = &bucket{objects: map[string]*Object{}}
		}
	case rec.DropBucket:
		delete(s.buckets, rec.Bucket)
	case rec.Upload != nil:
		rec.Upload.parts = map[int]part{}
		s.uploads[rec.Upload.ID] = rec.Upload
	case rec.Part != nil:
		if u := s.uploads[rec.UploadID]; u != nil {
			old, replaced := u.parts[rec.Part.Number]
			u.parts[rec.Part.Number] = *rec.Part
			if replaced {
				return []blob{old.Blob}
			}
		}
	case rec.Put != nil && b != nil:
		old := b.objects[rec.Put.Key]
		b.objects[rec.Put.Key] = rec.Put
		var orphans []blob
		if old == nil {
			i, _ := slices.BinarySearch(b.keys, rec.Put.Key)
			b.keys = slices.Insert(b.keys, i, rec.Put.Key)
		} else {
			orphans = slices.Clone(old.Blobs)
		}
		// Finishing an upload is the same commit as creating its object.
		return append(orphans, s.endUpload(rec.End, rec.Put.Blobs)...)
	case rec.Delete != "" && b != nil:
		if old := b.objects[rec.Delete]; old != nil {
			delete(b.objects, rec.Delete)
			i, _ := slices.BinarySearch(b.keys, rec.Delete)
			b.keys = slices.Delete(b.keys, i, i+1)
			return old.Blobs
		}
	case rec.End != "":
		return s.endUpload(rec.End, nil)
	}
	return nil
}

func (s *Store) endUpload(id string, kept []blob) (orphans []blob) {
	u := s.uploads[id]
	if u == nil {
		return nil
	}
	delete(s.uploads, id)
	for _, p := range u.parts {
		if !slices.Contains(kept, p.Blob) {
			orphans = append(orphans, p.Blob)
		}
	}
	return orphans
}

// live yields the shortest journal that rebuilds the current state.
func (s *Store) live() func(yield func(record) bool) {
	return func(yield func(record) bool) {
		for _, name := range slices.Sorted(maps.Keys(s.buckets)) {
			if !yield(record{Bucket: name, MakeBucket: true}) {
				return
			}
			b := s.buckets[name]
			for _, k := range b.keys {
				if !yield(record{Bucket: name, Put: b.objects[k]}) {
					return
				}
			}
		}
		for _, id := range slices.Sorted(maps.Keys(s.uploads)) {
			u := s.uploads[id]
			if !yield(record{Upload: u}) {
				return
			}
			for _, n := range slices.Sorted(maps.Keys(u.parts)) {
				p := u.parts[n]
				if !yield(record{UploadID: id, Part: &p}) {
					return
				}
			}
		}
	}
}

// countLive is how many records live yields, without going through them.
func (s *Store) countLive() int {
	n := len(s.buckets) + len(s.uploads)
	for _, b := range s.buckets {
		n += len(b.keys)
	}
	for _, u := range s.uploads {
		n += len(u.parts)
	}
	return n
}

// compact rewrites the journal once most of it is history.
func (s *Store) compact() error {
	if s.garbage < 1000 || s.garbage < 2*s.countLive() {
		return nil
	}
	if err := s.journal.rewrite(s.live()); err != nil {
		return err
	}
	s.garbage = 0
	return nil
}

// sweep removes blobs written by a process that died before its commit.
func (s *Store) sweep() error {
	used := map[string]bool{}
	for rec := range s.live() {
		if rec.Put != nil {
			for _, b := range rec.Put.Blobs {
				used[b.ID] = true
			}
		}
		if rec.Part != nil {
			used[rec.Part.Blob.ID] = true
		}
	}
	files, err := os.ReadDir(filepath.Join(s.dir, "blobs"))
	if err != nil {
		return err
	}
	for _, f := range files {
		if !used[f.Name()] {
			if err := os.Remove(s.blobPath(f.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Store) blobPath(id string) string { return filepath.Join(s.dir, "blobs", id) }

// commitRecord is the only way state changes. check runs with every other
// writer stopped, which is what makes conditional requests atomic.
func (s *Store) commitRecord(rec record, check func() error) error {
	s.commit.Lock()
	defer s.commit.Unlock()
	if check != nil {
		if err := check(); err != nil {
			return err
		}
	}
	if err := s.journal.append(rec); err != nil {
		return err
	}
	s.mu.Lock()
	orphans := s.apply(rec)
	s.garbage += len(orphans)
	if rec.Delete != "" || rec.End != "" {
		s.garbage++
	}
	s.discard(orphans)
	s.mu.Unlock()
	// The commit is done; a failed clean-up of the journal is not its failure.
	_ = s.compact()
	return nil
}

// discard removes blobs now, or when their last reader closes. Needs s.mu.
func (s *Store) discard(blobs []blob) {
	for _, b := range blobs {
		if s.pins[b.ID] > 0 {
			s.doomed[b.ID] = true
			continue
		}
		// What cannot be removed is an orphan for the next sweep.
		_ = os.Remove(s.blobPath(b.ID))
	}
}

// writeBlob streams the body to a new file and makes it durable.
func (s *Store) writeBlob(ctx context.Context, body io.Reader) (b blob, sum []byte, err error) {
	b.ID = randomID()
	f, err := os.OpenFile(s.blobPath(b.ID), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return b, nil, err
	}
	h := md5.New()
	b.Size, err = io.CopyBuffer(io.MultiWriter(f, h), ctxReader{ctx, body}, make([]byte, 128<<10))
	if err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err == nil {
		err = syncDir(filepath.Join(s.dir, "blobs"))
	}
	if err != nil {
		_ = os.Remove(s.blobPath(b.ID))
		return b, nil, err
	}
	return b, h.Sum(nil), nil
}

// dropUnnamed removes the blob of a write that failed. When the journal may name
// it after all, it stays for the next Open, which knows.
func (s *Store) dropUnnamed(b blob, failure error) {
	if !errors.Is(failure, errUncertain) {
		_ = os.Remove(s.blobPath(b.ID))
	}
}

// validText is what the journal gives back after a restart.
func validText(s string) string { return strings.ToValidUTF8(s, "\uFFFD") }

type ctxReader struct {
	ctx context.Context
	io.Reader
}

func (r ctxReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}

func randomID() string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// Condition of a write, from the If-Match and If-None-Match headers.
type Condition struct {
	Absent bool   // the key must not exist
	ETag   string // the key must hold this version, or any version when "*"
}

func (s *Store) check(bucketName, key string, c Condition) error {
	if !utf8.ValidString(key) {
		// The JSON of the journal would hold another key.
		return fmt.Errorf("%w: the key is not UTF-8", errInvalidArgument)
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	b := s.buckets[bucketName]
	if b == nil {
		return ErrNoSuchBucket
	}
	o := b.objects[key]
	switch {
	case c.Absent && o != nil:
		return ErrPrecondition
	case c.ETag != "" && o == nil:
		return ErrNoSuchKey
	case c.ETag != "" && c.ETag != "*" && o.ETag != c.ETag:
		return ErrPrecondition
	}
	return nil
}

// CreateBucket is idempotent.
func (s *Store) CreateBucket(name string) error {
	if len(name) < 3 || len(name) > 63 || strings.Trim(name, "abcdefghijklmnopqrstuvwxyz0123456789.-") != "" || strings.ContainsAny(name[:1], ".-") {
		return ErrInvalidBucket
	}
	s.mu.RLock()
	_, exists := s.buckets[name]
	s.mu.RUnlock()
	if exists {
		return nil
	}
	return s.commitRecord(record{Bucket: name, MakeBucket: true}, nil)
}

// DeleteBucket refuses to remove one that still holds objects.
func (s *Store) DeleteBucket(name string) error {
	return s.commitRecord(record{Bucket: name, DropBucket: true}, func() error {
		s.mu.RLock()
		defer s.mu.RUnlock()
		switch b := s.buckets[name]; {
		case b == nil:
			return ErrNoSuchBucket
		case len(b.keys) > 0:
			return ErrBucketNotEmpty
		}
		return nil
	})
}

// Buckets lists the names in order.
func (s *Store) Buckets() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Sorted(maps.Keys(s.buckets))
}

// Put stores an object. Of many concurrent writers with the same condition,
// one succeeds.
func (s *Store) Put(ctx context.Context, bucketName, key, contentType string, body io.Reader, c Condition) (*Object, error) {
	// Fail before the upload when the answer is already known.
	if err := s.check(bucketName, key, c); err != nil {
		return nil, err
	}
	b, sum, err := s.writeBlob(ctx, body)
	if err != nil {
		return nil, err
	}
	o := &Object{Key: key, Size: b.Size, ETag: hex.EncodeToString(sum), Modified: time.Now().UnixMilli(), Type: validText(contentType), Blobs: []blob{b}}
	if err := s.commitRecord(record{Bucket: bucketName, Put: o}, func() error { return s.check(bucketName, key, c) }); err != nil {
		s.dropUnnamed(b, err)
		return nil, err
	}
	return o, nil
}

// Delete succeeds when the key does not exist, like S3.
func (s *Store) Delete(bucketName, key string, c Condition) error {
	exists := c
	if exists.ETag == "" {
		exists.ETag = "*"
	}
	err := s.commitRecord(record{Bucket: bucketName, Delete: key}, func() error { return s.check(bucketName, key, exists) })
	if errors.Is(err, ErrNoSuchKey) && c.ETag == "" {
		return nil
	}
	return err
}

// Stat returns the current version of an object.
func (s *Store) Stat(bucketName, key string) (*Object, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.stat(bucketName, key)
}

func (s *Store) stat(bucketName, key string) (*Object, error) {
	b := s.buckets[bucketName]
	if b == nil {
		return nil, ErrNoSuchBucket
	}
	if o := b.objects[key]; o != nil {
		return o, nil
	}
	return nil, ErrNoSuchKey
}

// Get opens the current version. The reader keeps that version even if the
// object is replaced or deleted meanwhile.
func (s *Store) Get(bucketName, key string) (*Object, io.ReadSeekCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	o, err := s.stat(bucketName, key)
	if err != nil {
		return nil, nil, err
	}
	for _, b := range o.Blobs {
		s.pins[b.ID]++
	}
	return o, &reader{s: s, o: o}, nil
}

func (s *Store) unpin(blobs []blob) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, b := range blobs {
		if s.pins[b.ID]--; s.pins[b.ID] > 0 {
			continue
		}
		delete(s.pins, b.ID)
		if s.doomed[b.ID] {
			delete(s.doomed, b.ID)
			_ = os.Remove(s.blobPath(b.ID))
		}
	}
}

// reader joins the blobs of one object, with at most one file open.
type reader struct {
	s      *Store
	o      *Object
	pos    int64
	f      *os.File
	open   int // index of the open blob
	closed bool
}

func (r *reader) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekCurrent:
		offset += r.pos
	case io.SeekEnd:
		offset += r.o.Size
	}
	if offset < 0 {
		return 0, os.ErrInvalid
	}
	r.pos = offset
	return offset, nil
}

func (r *reader) Read(p []byte) (int, error) {
	if r.closed {
		return 0, os.ErrClosed
	}
	at := r.pos
	for i, b := range r.o.Blobs {
		if at >= b.Size {
			at -= b.Size
			continue
		}
		if r.f == nil || r.open != i {
			if r.f != nil {
				_ = r.f.Close()
			}
			f, err := os.Open(r.s.blobPath(b.ID))
			if err != nil {
				return 0, err
			}
			r.f, r.open = f, i
		}
		n, err := r.f.ReadAt(p[:min(int64(len(p)), b.Size-at)], at)
		r.pos += int64(n)
		if errors.Is(err, io.EOF) && n > 0 {
			err = nil
		} else if errors.Is(err, io.EOF) {
			err = fmt.Errorf("blob %s is shorter than %d bytes", b.ID, b.Size)
		}
		return n, err
	}
	return 0, io.EOF
}

func (r *reader) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	var err error
	if r.f != nil {
		err = r.f.Close()
	}
	r.s.unpin(r.o.Blobs)
	return err
}

// Page is one answer of List.
type Page struct {
	Objects  []*Object
	Prefixes []string
	Next     string // continuation token, empty on the last page
}

// List returns keys in order. Keys that share the text between the prefix and
// the next delimiter collapse into one entry of Prefixes.
func (s *Store) List(bucketName, prefix, delimiter, after, token string, limit int) (Page, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var p Page
	b := s.buckets[bucketName]
	if b == nil {
		return p, ErrNoSuchBucket
	}
	// The first key that is not smaller than k and not under it.
	past := func(k string) int {
		return sort.Search(len(b.keys), func(i int) bool { return b.keys[i] > k && !strings.HasPrefix(b.keys[i], k) })
	}
	i := sort.SearchStrings(b.keys, prefix)
	if after != "" {
		i = max(i, sort.Search(len(b.keys), func(i int) bool { return b.keys[i] > after }))
	}
	if token != "" {
		raw, err := base64.RawURLEncoding.DecodeString(token)
		if err != nil || len(raw) == 0 {
			return p, fmt.Errorf("%w: continuation-token", errInvalidArgument)
		}
		if last := string(raw[1:]); raw[0] == 'p' {
			i = past(last)
		} else {
			i = sort.Search(len(b.keys), func(i int) bool { return b.keys[i] > last })
		}
	}
	last := ""
	for n := 0; i < len(b.keys) && strings.HasPrefix(b.keys[i], prefix); n++ {
		if n == limit {
			p.Next = base64.RawURLEncoding.EncodeToString([]byte(last))
			break
		}
		k := b.keys[i]
		if delimiter != "" {
			if at := strings.Index(k[len(prefix):], delimiter); at >= 0 {
				group := k[:len(prefix)+at+len(delimiter)]
				p.Prefixes = append(p.Prefixes, group)
				i, last = past(group), "p"+group
				continue
			}
		}
		p.Objects = append(p.Objects, b.objects[k])
		i, last = i+1, "k"+k
	}
	return p, nil
}

// CreateUpload starts a multipart upload, which survives a restart. It also ends
// the abandoned ones, so that they cannot pile up while the store runs.
func (s *Store) CreateUpload(bucketName, key, contentType string) (string, error) {
	if err := s.expireUploads(); err != nil {
		return "", err
	}
	u := &upload{ID: randomID(), Bucket: bucketName, Key: key, Type: validText(contentType), Started: time.Now().UnixMilli()}
	return u.ID, s.commitRecord(record{Upload: u}, func() error { return s.check(bucketName, key, Condition{}) })
}

func (s *Store) expireUploads() error {
	var old []*upload
	s.mu.RLock()
	for _, u := range s.uploads {
		if time.Since(time.UnixMilli(u.Started)) > uploadTTL {
			old = append(old, u)
		}
	}
	s.mu.RUnlock()
	var failed error
	for _, u := range old {
		// Its client, or another request like this one, may have ended it.
		if err := s.AbortUpload(u.Bucket, u.Key, u.ID); !errors.Is(err, ErrNoSuchUpload) {
			failed = errors.Join(failed, err)
		}
	}
	return failed
}

func (s *Store) findUpload(id, bucketName, key string) (*upload, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if u := s.uploads[id]; u != nil && u.Bucket == bucketName && u.Key == key {
		c := *u
		c.parts = maps.Clone(u.parts)
		return &c, nil
	}
	return nil, ErrNoSuchUpload
}

// PutPart stores or replaces one part.
func (s *Store) PutPart(ctx context.Context, bucketName, key, id string, number int, body io.Reader) (string, error) {
	if _, err := s.findUpload(id, bucketName, key); err != nil {
		return "", err
	}
	b, sum, err := s.writeBlob(ctx, body)
	if err != nil {
		return "", err
	}
	p := &part{Number: number, ETag: hex.EncodeToString(sum), Blob: b}
	err = s.commitRecord(record{UploadID: id, Part: p}, func() error { _, err := s.findUpload(id, bucketName, key); return err })
	if err != nil {
		s.dropUnnamed(b, err)
	}
	return p.ETag, err
}

// Parts lists what an upload holds, in order.
func (s *Store) Parts(bucketName, key, id string) ([]part, error) {
	u, err := s.findUpload(id, bucketName, key)
	if err != nil {
		return nil, err
	}
	return slices.SortedFunc(maps.Values(u.parts), func(a, b part) int { return a.Number - b.Number }), nil
}

// CompleteUpload turns the chosen parts into an object.
func (s *Store) CompleteUpload(bucketName, key, id string, chosen []part, c Condition) (*Object, error) {
	u, err := s.findUpload(id, bucketName, key)
	if err != nil {
		return nil, err
	}
	o := &Object{Key: key, Modified: time.Now().UnixMilli(), Type: u.Type}
	h := md5.New()
	for i, want := range chosen {
		have, ok := u.parts[want.Number]
		if !ok || have.ETag != want.ETag || (i > 0 && want.Number <= chosen[i-1].Number) {
			return nil, ErrInvalidPart
		}
		sum, _ := hex.DecodeString(have.ETag)
		h.Write(sum)
		o.Size += have.Blob.Size
		o.Blobs = append(o.Blobs, have.Blob)
	}
	if len(o.Blobs) == 0 {
		return nil, ErrInvalidPart
	}
	o.ETag = fmt.Sprintf("%x-%d", h.Sum(nil), len(o.Blobs))
	err = s.commitRecord(record{Bucket: bucketName, Put: o, End: id}, func() error {
		now, err := s.findUpload(id, bucketName, key)
		if err != nil {
			return err
		}
		for _, p := range chosen {
			// The part was replaced between our read and the commit.
			if now.parts[p.Number].Blob != u.parts[p.Number].Blob {
				return ErrInvalidPart
			}
		}
		return s.check(bucketName, key, c)
	})
	return o, err
}

// AbortUpload throws the parts away.
func (s *Store) AbortUpload(bucketName, key, id string) error {
	return s.commitRecord(record{End: id}, func() error { _, err := s.findUpload(id, bucketName, key); return err })
}
