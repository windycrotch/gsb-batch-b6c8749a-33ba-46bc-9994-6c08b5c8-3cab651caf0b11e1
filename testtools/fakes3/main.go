// Command fakes3 is a minimal, in-memory S3-compatible object store used by
// the local acceptance harness. It implements only the operations Dekho uses:
// multipart uploads, object GET/PUT/DELETE and ListObjectsV2. It is not a
// general-purpose S3 server and must never be used outside local testing.
package main

import (
	"crypto/md5"
	"encoding/xml"
	"flag"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type part struct {
	etag string
	data []byte
}

type multipart struct {
	key   string
	parts map[int32]*part
}

type object struct {
	data        []byte
	contentType string
	modified    time.Time
}

type store struct {
	mu         sync.Mutex
	buckets    map[string]map[string]*object
	uploads    map[string]*multipart
	uploadSeq  int
	expireDate time.Time
}

func newStore() *store {
	return &store{
		buckets:    make(map[string]map[string]*object),
		uploads:    make(map[string]*multipart),
		expireDate: time.Now().UTC(),
	}
}

func etagOf(data []byte) string {
	sum := md5.Sum(data)
	return fmt.Sprintf("\"%x\"", sum)
}

func main() {
	addr := flag.String("addr", "127.0.0.1:9000", "listen address")
	flag.Parse()
	s := newStore()
	mux := http.NewServeMux()
	mux.HandleFunc("/", s.handle)
	fmt.Printf("fakes3 listening on %s\n", *addr)
	if err := http.ListenAndServe(*addr, mux); err != nil {
		panic(err)
	}
}

// handle routes path-style requests: /<bucket>/<key...>?<query>
func (s *store) handle(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/healthz" {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
		return
	}
	bucket, key := splitPath(r.URL.Path)
	if bucket == "" {
		http.Error(w, "missing bucket", http.StatusBadRequest)
		return
	}
	query := r.URL.Query()
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case r.Method == http.MethodPost && query.Has("uploads"):
		s.createMultipart(w, bucket, key)
	case r.Method == http.MethodPost && query.Has("delete"):
		s.deleteObjects(w, bucket, r)
	case r.Method == http.MethodPut && query.Has("partNumber") && query.Has("uploadId"):
		s.putPart(w, bucket, key, query, r)
	case r.Method == http.MethodGet && query.Has("uploadId"):
		s.listParts(w, query.Get("uploadId"))
	case r.Method == http.MethodPost && query.Has("uploadId"):
		s.completeMultipart(w, bucket, query.Get("uploadId"), r)
	case r.Method == http.MethodDelete && query.Has("uploadId"):
		delete(s.uploads, query.Get("uploadId"))
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodPut && key != "":
		s.putObject(w, bucket, key, r)
	case r.Method == http.MethodGet && key != "":
		s.getObject(w, bucket, key)
	case r.Method == http.MethodHead && key != "":
		s.headObject(w, bucket, key)
	case r.Method == http.MethodDelete && key != "":
		delete(s.buckets[bucket], key)
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodGet && key == "":
		s.listObjects(w, bucket, query)
	default:
		http.Error(w, "unsupported operation", http.StatusNotImplemented)
	}
}

func splitPath(path string) (string, string) {
	path = strings.TrimPrefix(path, "/")
	if path == "" {
		return "", ""
	}
	bucket, key, _ := strings.Cut(path, "/")
	return bucket, key
}

func (s *store) bucket(name string) map[string]*object {
	if s.buckets[name] == nil {
		s.buckets[name] = make(map[string]*object)
	}
	return s.buckets[name]
}

func (s *store) createMultipart(w http.ResponseWriter, bucket, key string) {
	if key == "" {
		http.Error(w, "missing key", http.StatusBadRequest)
		return
	}
	s.uploadSeq++
	id := fmt.Sprintf("upload-%d", s.uploadSeq)
	s.uploads[id] = &multipart{key: key, parts: make(map[int32]*part)}
	fmt.Printf("create multipart bucket=%s key=%s id=%s\n", bucket, key, id)
	w.Header().Set("Content-Type", "application/xml")
	_, _ = io.WriteString(w, xml.Header+`<InitiateMultipartUploadResult><Bucket>`+bucket+`</Bucket><Key>`+key+`</Key><UploadId>`+id+`</UploadId></InitiateMultipartUploadResult>`)
}

func (s *store) listParts(w http.ResponseWriter, id string) {
	mp, ok := s.uploads[id]
	if !ok {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, xml.Header+`<Error><Code>NoSuchUpload</Code><Message>The specified upload does not exist.</Message></Error>`)
		return
	}
	numbers := make([]int32, 0, len(mp.parts))
	for number := range mp.parts {
		numbers = append(numbers, number)
	}
	sort.Slice(numbers, func(i, j int) bool { return numbers[i] < numbers[j] })
	var builder strings.Builder
	builder.WriteString(xml.Header)
	builder.WriteString(`<ListPartsResult><Key>` + mp.key + `</Key><UploadId>` + id + `</UploadId><IsTruncated>false</IsTruncated>`)
	for _, number := range numbers {
		p := mp.parts[number]
		builder.WriteString(`<Part><PartNumber>` + strconv.Itoa(int(number)) + `</PartNumber><ETag>` + p.etag + `</ETag><Size>` + strconv.Itoa(len(p.data)) + `</Size></Part>`)
	}
	builder.WriteString(`</ListPartsResult>`)
	w.Header().Set("Content-Type", "application/xml")
	_, _ = io.WriteString(w, builder.String())
}

func (s *store) putPart(w http.ResponseWriter, bucket, key string, query map[string][]string, r *http.Request) {
	id := query["uploadId"][0]
	mp, ok := s.uploads[id]
	if !ok {
		http.Error(w, "unknown upload", http.StatusNotFound)
		return
	}
	number, err := strconv.ParseInt(query["partNumber"][0], 10, 32)
	if err != nil {
		http.Error(w, "bad part number", http.StatusBadRequest)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "read body", http.StatusInternalServerError)
		return
	}
	mp.parts[int32(number)] = &part{etag: etagOf(body), data: body}
	w.Header().Set("ETag", mp.parts[int32(number)].etag)
	w.WriteHeader(http.StatusOK)
}

func (s *store) completeMultipart(w http.ResponseWriter, bucket, id string, r *http.Request) {
	mp, ok := s.uploads[id]
	if !ok {
		http.Error(w, "unknown upload", http.StatusNotFound)
		return
	}
	var request struct {
		Parts []struct {
			PartNumber int32  `xml:"PartNumber"`
			ETag       string `xml:"ETag"`
		} `xml:"Part"`
	}
	if err := xml.NewDecoder(r.Body).Decode(&request); err != nil {
		http.Error(w, "bad completion body: "+err.Error(), http.StatusBadRequest)
		return
	}
	var assembled []byte
	var expected []int32
	for _, p := range request.Parts {
		stored, ok := mp.parts[p.PartNumber]
		if !ok {
			http.Error(w, "missing part", http.StatusBadRequest)
			return
		}
		if stored.etag != p.ETag && strings.Trim(stored.etag, "\"") != strings.Trim(p.ETag, "\"") {
			http.Error(w, "etag mismatch", http.StatusBadRequest)
			return
		}
		assembled = append(assembled, stored.data...)
		expected = append(expected, p.PartNumber)
	}
	sort.Slice(expected, func(i, j int) bool { return expected[i] < expected[j] })
	for i, n := range expected {
		if int(n) != i+1 {
			http.Error(w, "parts out of order", http.StatusBadRequest)
			return
		}
	}
	s.bucket(bucket)[mp.key] = &object{data: assembled, contentType: "application/octet-stream", modified: time.Now().UTC()}
	fmt.Printf("complete multipart bucket=%s key=%s size=%d\n", bucket, mp.key, len(assembled))
	delete(s.uploads, id)
	w.Header().Set("Content-Type", "application/xml")
	_, _ = io.WriteString(w, xml.Header+`<CompleteMultipartUploadResult><Bucket>`+bucket+`</Bucket><Key>`+mp.key+`</Key><ETag>`+etagOf(assembled)+`</ETag></CompleteMultipartUploadResult>`)
}

func (s *store) putObject(w http.ResponseWriter, bucket, key string, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "read body", http.StatusInternalServerError)
		return
	}
	s.bucket(bucket)[key] = &object{data: body, contentType: r.Header.Get("Content-Type"), modified: time.Now().UTC()}
	fmt.Printf("put object bucket=%s key=%s size=%d\n", bucket, key, len(body))
	w.Header().Set("ETag", etagOf(body))
	w.WriteHeader(http.StatusOK)
}

func (s *store) getObject(w http.ResponseWriter, bucket, key string) {
	obj, ok := s.bucket(bucket)[key]
	if !ok {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, xml.Header+`<Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>`)
		return
	}
	if obj.contentType != "" {
		w.Header().Set("Content-Type", obj.contentType)
	}
	w.Header().Set("ETag", etagOf(obj.data))
	w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(obj.data)
}

func (s *store) headObject(w http.ResponseWriter, bucket, key string) {
	obj, ok := s.bucket(bucket)[key]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
	w.Header().Set("Content-Type", obj.contentType)
	w.Header().Set("ETag", etagOf(obj.data))
	w.WriteHeader(http.StatusOK)
}

func (s *store) deleteObjects(w http.ResponseWriter, bucket string, r *http.Request) {
	var request struct {
		Objects []struct {
			Key string `xml:"Key"`
		} `xml:"Delete>Object"`
	}
	_ = xml.NewDecoder(r.Body).Decode(&request)
	for _, obj := range request.Objects {
		delete(s.bucket(bucket), obj.Key)
	}
	w.WriteHeader(http.StatusOK)
}

func (s *store) listObjects(w http.ResponseWriter, bucket string, query map[string][]string) {
	prefix := ""
	if values, ok := query["prefix"]; ok && len(values) > 0 {
		prefix = values[0]
	}
	keys := make([]string, 0, len(s.buckets[bucket]))
	for key := range s.buckets[bucket] {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	var builder strings.Builder
	builder.WriteString(xml.Header)
	builder.WriteString(`<ListBucketResult><Name>` + bucket + `</Name><Prefix>` + prefix + `</Prefix><KeyCount>` + strconv.Itoa(len(keys)) + `</KeyCount><IsTruncated>false</IsTruncated>`)
	for _, key := range keys {
		obj := s.buckets[bucket][key]
		builder.WriteString(`<Contents><Key>` + key + `</Key><LastModified>` + obj.modified.Format(time.RFC3339) + `</LastModified><ETag>` + etagOf(obj.data) + `</ETag><Size>` + strconv.Itoa(len(obj.data)) + `</Size><StorageClass>STANDARD</StorageClass></Contents>`)
	}
	builder.WriteString(`</ListBucketResult>`)
	w.Header().Set("Content-Type", "application/xml")
	_, _ = io.WriteString(w, builder.String())
}
