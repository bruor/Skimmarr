package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

const (
	defaultS3ReadAheadSize         = 2 * 1024 * 1024 // 2MB initial streaming read window
	defaultS3RequestTimeout        = 120 * time.Second
	defaultS3ResponseHeaderTimeout = 60 * time.Second
	defaultS3RecomposeTimeout      = 30 * time.Minute
	defaultS3ControlTimeout        = 30 * time.Second
	defaultS3DataTimeout           = 5 * time.Minute
	defaultS3ReadIdleTimeout       = 15 * time.Second
	defaultS3IdleConnTimeout       = 60 * time.Second
	s3DeleteBatchSize              = 100
)

// S3StorageBackend implements StorageBackend using any S3-compatible service
type S3StorageBackend struct {
	readClient                *s3.Client
	writeClient               *s3.Client
	controlClient             *s3.Client
	readTransport             *http.Transport
	writeTransport            *http.Transport
	controlTransport          *http.Transport
	bucket                    string
	chunkSize                 int64
	uploadConcurrency         int
	recomposeConcurrency      int
	requestTimeout            time.Duration
	recomposeTimeout          time.Duration
	readIdleTimeout           time.Duration
	hasExplicitRequestTimeout bool
	readBuffers               *s3ReadBufferManager
	mu                        sync.RWMutex
	metaCache                 map[string]FileMeta
}

func newS3Transport(maxIdle, maxIdlePerHost, readBufSize, writeBufSize int, respHdrTimeout time.Duration) *http.Transport {
	return &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: respHdrTimeout,
		ExpectContinueTimeout: 2 * time.Second,
		MaxIdleConns:          maxIdle,
		MaxIdleConnsPerHost:   maxIdlePerHost,
		IdleConnTimeout:       defaultS3IdleConnTimeout,
		ReadBufferSize:        readBufSize,
		WriteBufferSize:       writeBufSize,
		ForceAttemptHTTP2:     false,
		// Explicit non-nil empty map prevents Go's transport from negotiating ALPN HTTP/2 over TLS.
		TLSNextProto: make(map[string]func(authority string, c *tls.Conn) http.RoundTripper),
	}
}

func newS3ClientWithTransport(cfg S3Config, baseEndpoint *string, creds aws.CredentialsProvider, transport *http.Transport) *s3.Client {
	return s3.New(s3.Options{
		Region:       cfg.Region,
		BaseEndpoint: baseEndpoint,
		UsePathStyle: cfg.UsePathStyle,
		Credentials:  creds,
		HTTPClient: &http.Client{
			Transport: transport,
		},
	})
}

// NewS3StorageBackend initializes an S3StorageBackend from S3Config
func NewS3StorageBackend(cfg S3Config) (*S3StorageBackend, error) {
	if cfg.Bucket == "" {
		return nil, errors.New("s3 bucket must not be empty")
	}

	var baseEndpoint *string
	if cfg.Endpoint != "" {
		endpoint := cfg.Endpoint
		if !strings.HasPrefix(endpoint, "http://") && !strings.HasPrefix(endpoint, "https://") {
			if cfg.DisableSSL {
				endpoint = "http://" + endpoint
			} else {
				endpoint = "https://" + endpoint
			}
		}
		baseEndpoint = aws.String(endpoint)
	}

	hasExplicitReqTimeout := cfg.RequestTimeout > 0
	reqTimeout := cfg.RequestTimeout
	if reqTimeout <= 0 {
		reqTimeout = defaultS3RequestTimeout
	}
	recompTimeout := cfg.RecomposeTimeout
	if recompTimeout <= 0 {
		recompTimeout = defaultS3RecomposeTimeout
	}
	respHdrTimeout := cfg.ResponseHeaderTimeout
	if respHdrTimeout <= 0 {
		respHdrTimeout = defaultS3ResponseHeaderTimeout
	}
	if reqTimeout < respHdrTimeout {
		respHdrTimeout = reqTimeout
	}

	readRespHdrTimeout := respHdrTimeout
	if readRespHdrTimeout > defaultS3ReadIdleTimeout {
		readRespHdrTimeout = defaultS3ReadIdleTimeout
	}
	readIdleTimeout := defaultS3ReadIdleTimeout
	if hasExplicitReqTimeout && reqTimeout > 0 && reqTimeout < readIdleTimeout {
		readIdleTimeout = reqTimeout
	}

	ctrlTimeout := defaultS3ControlTimeout
	if hasExplicitReqTimeout && reqTimeout > 0 {
		ctrlTimeout = reqTimeout
	} else if reqTimeout > 0 && reqTimeout < ctrlTimeout {
		ctrlTimeout = reqTimeout
	}
	ctrlRespHdrTimeout := respHdrTimeout
	if ctrlTimeout > 0 && ctrlTimeout < ctrlRespHdrTimeout {
		ctrlRespHdrTimeout = ctrlTimeout
	}

	readTransport := newS3Transport(64, 32, 512*1024, 0, readRespHdrTimeout)
	writeTransport := newS3Transport(32, 16, 0, 512*1024, respHdrTimeout)
	controlTransport := newS3Transport(32, 16, 0, 0, ctrlRespHdrTimeout)

	creds := credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, "")
	readClient := newS3ClientWithTransport(cfg, baseEndpoint, creds, readTransport)
	writeClient := newS3ClientWithTransport(cfg, baseEndpoint, creds, writeTransport)
	controlClient := newS3ClientWithTransport(cfg, baseEndpoint, creds, controlTransport)

	chunkSize := cfg.ChunkSize
	if chunkSize <= 0 {
		chunkSize = 64 * 1024 * 1024
	}

	uploadConc := clampConcurrency(cfg.UploadConcurrency, 4)
	recomposeConc := clampConcurrency(cfg.RecomposeConcurrency, 6)

	return &S3StorageBackend{
		readClient:                readClient,
		writeClient:               writeClient,
		controlClient:             controlClient,
		readTransport:             readTransport,
		writeTransport:            writeTransport,
		controlTransport:          controlTransport,
		bucket:                    cfg.Bucket,
		chunkSize:                 chunkSize,
		uploadConcurrency:         uploadConc,
		recomposeConcurrency:      recomposeConc,
		requestTimeout:            reqTimeout,
		recomposeTimeout:          recompTimeout,
		readIdleTimeout:           readIdleTimeout,
		hasExplicitRequestTimeout: hasExplicitReqTimeout,
		readBuffers:               newS3ReadBufferManager(cfg, readIdleTimeout),
		metaCache:                 make(map[string]FileMeta),
	}, nil
}

func withBoundedTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if d <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, d)
}

func (b *S3StorageBackend) controlTimeout() time.Duration {
	if b.hasExplicitRequestTimeout && b.requestTimeout > 0 {
		return b.requestTimeout
	}
	if b.requestTimeout > 0 && b.requestTimeout < defaultS3ControlTimeout {
		return b.requestTimeout
	}
	return defaultS3ControlTimeout
}

func (b *S3StorageBackend) partCopyTimeout() time.Duration {
	if b.requestTimeout > 0 {
		return b.requestTimeout
	}
	return defaultS3RequestTimeout
}

func (b *S3StorageBackend) dataTransferTimeout() time.Duration {
	if b.hasExplicitRequestTimeout && b.requestTimeout > 0 {
		return b.requestTimeout
	}
	if b.requestTimeout > defaultS3DataTimeout {
		return b.requestTimeout
	}
	return defaultS3DataTimeout
}

func (b *S3StorageBackend) effectiveRecomposeTimeout() time.Duration {
	if b.recomposeTimeout > 0 {
		return b.recomposeTimeout
	}
	return defaultS3RecomposeTimeout
}

func (b *S3StorageBackend) ChunkSize() int64 {
	return b.chunkSize
}

func (b *S3StorageBackend) UploadConcurrency() int {
	return b.uploadConcurrency
}

func (b *S3StorageBackend) RecomposeConcurrency() int {
	return b.recomposeConcurrency
}

func (b *S3StorageBackend) Type() string {
	return "s3"
}

func (b *S3StorageBackend) monolithicKey(key string) string {
	return "vod/" + key
}

func (b *S3StorageBackend) chunkKey(key string, chunkIndex int) string {
	return fmt.Sprintf("chunks/%s/chunk_%05d.bin", key, chunkIndex)
}

func (b *S3StorageBackend) metaToMap(meta FileMeta) map[string]string {
	m := make(map[string]string)
	if meta.URL != "" {
		m["upstream-url"] = redactUpstreamURL(meta.URL)
	}
	if meta.TotalSize > 0 {
		m["total-size"] = strconv.FormatInt(meta.TotalSize, 10)
	}
	if meta.ContentType != "" {
		m["content-type"] = meta.ContentType
	}
	if meta.ETag != "" {
		m["etag"] = meta.ETag
	}
	if meta.LastModified != "" {
		m["last-modified"] = meta.LastModified
	}
	if meta.LastValidated > 0 {
		m["last-validated"] = strconv.FormatInt(meta.LastValidated, 10)
	}
	if meta.TailMetaOffset > 0 {
		m["tail-meta-offset"] = strconv.FormatInt(meta.TailMetaOffset, 10)
	}
	return m
}

func (b *S3StorageBackend) mapToMeta(m map[string]string) FileMeta {
	var meta FileMeta
	if m == nil {
		return meta
	}
	for k, v := range m {
		kLower := strings.ToLower(k)
		switch {
		case strings.HasSuffix(kLower, "upstream-url"):
			meta.URL = v
		case strings.HasSuffix(kLower, "total-size"):
			if s, err := strconv.ParseInt(v, 10, 64); err == nil {
				meta.TotalSize = s
			}
		case strings.HasSuffix(kLower, "content-type"):
			meta.ContentType = v
		case strings.HasSuffix(kLower, "etag"):
			meta.ETag = v
		case strings.HasSuffix(kLower, "last-modified"):
			meta.LastModified = v
		case strings.HasSuffix(kLower, "last-validated"):
			if ts, err := strconv.ParseInt(v, 10, 64); err == nil {
				meta.LastValidated = ts
			}
		case strings.HasSuffix(kLower, "tail-meta-offset"):
			if off, err := strconv.ParseInt(v, 10, 64); err == nil && off > 0 {
				meta.TailMetaOffset = off
			}
		}
	}
	return meta
}

func (b *S3StorageBackend) Stat(ctx context.Context, key string) (*FileMeta, bool, error) {
	meta, _, exists, err := b.StatWithTier(ctx, key)
	return meta, exists, err
}

func isS3NotFoundError(err error) bool {
	if err == nil {
		return false
	}
	var nfe *types.NoSuchKey
	var notFound *types.NotFound
	var noSuchUpload *types.NoSuchUpload
	return errors.As(err, &nfe) || errors.As(err, &notFound) || errors.As(err, &noSuchUpload) ||
		strings.Contains(err.Error(), "404") || strings.Contains(err.Error(), "NotFound") ||
		strings.Contains(err.Error(), "NoSuchUpload")
}

func isS3NotImplementedError(err error) bool {
	if err == nil {
		return false
	}
	var apiErr interface{ ErrorCode() string }
	if errors.As(err, &apiErr) {
		code := strings.ToLower(apiErr.ErrorCode())
		if code == "notimplemented" || code == "methodnotallowed" {
			return true
		}
	}
	var httpErr interface{ HTTPStatusCode() int }
	if errors.As(err, &httpErr) {
		st := httpErr.HTTPStatusCode()
		if st == http.StatusNotImplemented || st == http.StatusMethodNotAllowed {
			return true
		}
	}
	msg := err.Error()
	return strings.Contains(msg, "NotImplemented") || strings.Contains(msg, "StatusCode: 501") || strings.Contains(msg, "StatusCode: 405")
}

func recordS3Outcome(err error) error {
	if err != nil {
		RecordS3Failure(err)
		return err
	}
	RecordS3Success()
	return nil
}

// Ping executes a lightweight ListObjectsV2 check to verify S3 reachability and update circuit state.
func (b *S3StorageBackend) Ping(ctx context.Context) error {
	if b == nil || b.controlClient == nil {
		return nil
	}
	callCtx, cancel := withBoundedTimeout(ctx, b.controlTimeout())
	defer cancel()
	_, err := b.controlClient.ListObjectsV2(callCtx, &s3.ListObjectsV2Input{
		Bucket:  aws.String(b.bucket),
		Prefix:  aws.String("vod/"),
		MaxKeys: aws.Int32(1),
	})
	return recordS3Outcome(err)
}

// HasMonolithic checks whether the sealed monolithic vod/<key> object exists in S3.
func (b *S3StorageBackend) HasMonolithic(ctx context.Context, key string) (bool, error) {
	targetKey := b.monolithicKey(key)
	callCtx, cancel := withBoundedTimeout(ctx, b.controlTimeout())
	defer cancel()
	_, err := b.controlClient.HeadObject(callCtx, &s3.HeadObjectInput{
		Bucket: aws.String(b.bucket),
		Key:    aws.String(targetKey),
	})
	if err != nil {
		if isS3NotFoundError(err) {
			RecordS3Success()
			return false, nil
		}
		RecordS3Failure(err)
		return false, err
	}
	RecordS3Success()
	return true, nil
}

func (b *S3StorageBackend) StatWithTier(ctx context.Context, key string) (*FileMeta, StorageTier, bool, error) {
	targetKey := b.monolithicKey(key)
	callCtx, cancel := withBoundedTimeout(ctx, b.controlTimeout())
	defer cancel()
	resp, err := b.controlClient.HeadObject(callCtx, &s3.HeadObjectInput{
		Bucket: aws.String(b.bucket),
		Key:    aws.String(targetKey),
	})
	if err != nil {
		if isS3NotFoundError(err) {
			RecordS3Success()
			if idx := getGlobalCacheIndex(); idx != nil {
				if entry, ok := idx.Get(key); ok && entry.PendingRecompose && entry.ChunkSize > 0 && entry.TotalParts > 0 && entry.Size > 0 {
					hasChunk0, herr := b.HasChunk(ctx, key, 0)
					if herr != nil {
						return nil, "", false, herr
					}
					if hasChunk0 {
						meta := FileMeta{
							URL:           entry.URL,
							TotalSize:     entry.Size,
							ContentType:   entry.ContentType,
							ETag:          entry.ETag,
							LastModified:  entry.LastModified,
							LastValidated: entry.LastValidated,
							Completed:     true,
						}
						return &meta, TierS3, true, nil
					}
					idx.ClearPendingRecompose(key)
				}
			}
			return nil, "", false, nil
		}
		RecordS3Failure(err)
		return nil, "", false, err
	}
	RecordS3Success()

	meta := b.mapToMeta(resp.Metadata)
	if meta.TotalSize == 0 && resp.ContentLength != nil {
		meta.TotalSize = *resp.ContentLength
	}
	meta.Completed = true

	b.mu.RLock()
	if b.metaCache != nil {
		if mc, ok := b.metaCache[key]; ok {
			b.mu.RUnlock()
			if mc.TotalSize <= 0 && meta.TotalSize > 0 {
				mc.TotalSize = meta.TotalSize
			}
			if mc.TailMetaOffset <= 0 && meta.TailMetaOffset > 0 {
				mc.TailMetaOffset = meta.TailMetaOffset
			}
			mc.Completed = true
			return &mc, TierS3, true, nil
		}
	}
	b.mu.RUnlock()

	if idx := getGlobalCacheIndex(); idx != nil {
		if entry, ok := idx.Get(key); ok {
			if entry.LastValidated > meta.LastValidated {
				meta.LastValidated = entry.LastValidated
			}
			if entry.ETag != "" && meta.ETag == "" {
				meta.ETag = entry.ETag
			}
			if entry.LastModified != "" && meta.LastModified == "" {
				meta.LastModified = entry.LastModified
			}
			if entry.ContentType != "" && meta.ContentType == "" {
				meta.ContentType = entry.ContentType
			}
			if entry.URL != "" && meta.URL == "" {
				meta.URL = entry.URL
			}
		}
	}
	return &meta, TierS3, true, nil
}

const s3ReadRequestTimeout = 30 * time.Second

type s3ReadSeeker struct {
	backend   *S3StorageBackend
	key       string
	totalSize int64
	offset    int64
	limitEnd  int64
	ctx       context.Context
	cancel    context.CancelFunc
	buf       *s3SlidingBuffer

	mu     sync.Mutex
	closed bool
}

func (r *s3ReadSeeker) Size() int64 {
	return r.totalSize
}

func (r *s3ReadSeeker) Tier() StorageTier {
	return TierS3
}

func (r *s3ReadSeeker) Close() error {
	if r.cancel != nil {
		r.cancel()
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	buf := r.buf
	r.buf = nil
	r.mu.Unlock()
	if buf != nil && r.backend != nil && r.backend.readBuffers != nil {
		r.backend.readBuffers.Release(buf)
	}
	return nil
}

func (r *s3ReadSeeker) Seek(offset int64, whence int) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	var newOffset int64
	switch whence {
	case io.SeekStart:
		newOffset = offset
	case io.SeekCurrent:
		newOffset = r.offset + offset
	case io.SeekEnd:
		newOffset = r.totalSize + offset
	default:
		return 0, errors.New("invalid whence")
	}

	if newOffset < 0 {
		return 0, errors.New("negative offset")
	}
	r.offset = newOffset
	return r.offset, nil
}

func (r *s3ReadSeeker) contextErr() error {
	if r.ctx != nil {
		return r.ctx.Err()
	}
	return nil
}

func (r *s3ReadSeeker) Read(p []byte) (int, error) {
	if err := r.contextErr(); err != nil {
		return 0, err
	}

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return 0, io.ErrClosedPipe
	}
	off := r.offset
	limitEnd := r.limitEnd
	buf := r.buf
	r.mu.Unlock()

	if off >= r.totalSize {
		return 0, io.EOF
	}
	if buf == nil {
		return 0, io.ErrClosedPipe
	}

	n, err := buf.ReadSomeAt(r.ctx, p, off, limitEnd)
	if n > 0 {
		r.mu.Lock()
		r.offset = off + int64(n)
		r.mu.Unlock()
	}
	return n, err
}

func (r *s3ReadSeeker) ReadAt(p []byte, off int64) (int, error) {
	if err := r.contextErr(); err != nil {
		return 0, err
	}
	if off < 0 {
		return 0, errors.New("negative offset")
	}
	if off >= r.totalSize {
		return 0, io.EOF
	}

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return 0, io.ErrClosedPipe
	}
	limitEnd := r.limitEnd
	buf := r.buf
	r.mu.Unlock()

	if buf == nil {
		return 0, io.ErrClosedPipe
	}
	return buf.ReadFullAt(r.ctx, p, off, limitEnd)
}

func (b *S3StorageBackend) Open(ctx context.Context, key string) (StorageReadSeeker, error) {
	meta, exists, err := b.Stat(ctx, key)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, os.ErrNotExist
	}
	return b.openForKey(ctx, key, meta.TotalSize), nil
}

// OpenWithMeta opens an S3 reader without issuing a HeadObject call when meta.TotalSize is already known,
// routing PendingRecompose assets through s3ChunkReadSeeker so Cache HITs serve from chunks/<key>/.
func (b *S3StorageBackend) OpenWithMeta(ctx context.Context, key string, meta *FileMeta, _ StorageTier) (StorageReadSeeker, error) {
	if meta != nil && meta.TotalSize > 0 {
		return b.openForKey(ctx, key, meta.TotalSize), nil
	}
	return b.Open(ctx, key)
}

func (b *S3StorageBackend) openForKey(ctx context.Context, key string, totalSize int64) StorageReadSeeker {
	if idx := getGlobalCacheIndex(); idx != nil {
		if entry, ok := idx.Get(key); ok && entry.PendingRecompose && entry.ChunkSize > 0 && entry.TotalParts > 0 {
			size := totalSize
			if size <= 0 {
				size = entry.Size
			}
			return b.openChunked(ctx, key, size, entry.ChunkSize)
		}
	}
	return b.openKnownSize(ctx, key, totalSize)
}

func (b *S3StorageBackend) openKnownSize(ctx context.Context, key string, totalSize int64) StorageReadSeeker {
	baseCtx := ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	readerCtx, cancel := context.WithCancel(baseCtx)

	info, _ := s3ReadClientInfoFromContext(baseCtx)
	var limitEnd int64
	if info.HasBoundedRange && info.RangeEnd >= info.RangeStart {
		limitEnd = info.RangeEnd + 1
		if totalSize > 0 && limitEnd > totalSize {
			limitEnd = totalSize
		}
	}

	opener := func(opCtx context.Context, off, length int64) (io.ReadCloser, error) {
		return b.openMonolithicRangeRaw(opCtx, key, off, length)
	}
	buf := b.readBuffers.Acquire(readerCtx, key, totalSize, 0, info, opener)

	return &s3ReadSeeker{
		backend:   b,
		key:       key,
		totalSize: totalSize,
		limitEnd:  limitEnd,
		ctx:       readerCtx,
		cancel:    cancel,
		buf:       buf,
	}
}

type s3ChunkReadSeeker struct {
	backend   *S3StorageBackend
	key       string
	totalSize int64
	chunkSize int64
	offset    int64
	limitEnd  int64
	ctx       context.Context
	cancel    context.CancelFunc
	buf       *s3SlidingBuffer

	mu     sync.Mutex
	closed bool
}

func (b *S3StorageBackend) openChunked(ctx context.Context, key string, totalSize, chunkSize int64) StorageReadSeeker {
	baseCtx := ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	readerCtx, cancel := context.WithCancel(baseCtx)

	info, _ := s3ReadClientInfoFromContext(baseCtx)
	var limitEnd int64
	if info.HasBoundedRange && info.RangeEnd >= info.RangeStart {
		limitEnd = info.RangeEnd + 1
		if totalSize > 0 && limitEnd > totalSize {
			limitEnd = totalSize
		}
	}

	var useMonolithic atomic.Bool
	opener := func(opCtx context.Context, off, length int64) (io.ReadCloser, error) {
		if !useMonolithic.Load() && chunkSize > 0 {
			chunkIdx := int(off / chunkSize)
			offsetInChunk := off - int64(chunkIdx)*chunkSize
			rc, err := b.openChunkRangeRaw(opCtx, key, chunkIdx, offsetInChunk, length)
			if err == nil {
				return rc, nil
			}
			if isS3NotFoundError(err) {
				useMonolithic.Store(true)
				return b.openMonolithicRangeRaw(opCtx, key, off, length)
			}
			return nil, err
		}
		return b.openMonolithicRangeRaw(opCtx, key, off, length)
	}

	buf := b.readBuffers.Acquire(readerCtx, key, totalSize, chunkSize, info, opener)

	return &s3ChunkReadSeeker{
		backend:   b,
		key:       key,
		totalSize: totalSize,
		chunkSize: chunkSize,
		limitEnd:  limitEnd,
		ctx:       readerCtx,
		cancel:    cancel,
		buf:       buf,
	}
}

func (r *s3ChunkReadSeeker) Size() int64 {
	return r.totalSize
}

func (r *s3ChunkReadSeeker) Tier() StorageTier {
	return TierS3
}

func (r *s3ChunkReadSeeker) Close() error {
	if r.cancel != nil {
		r.cancel()
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	buf := r.buf
	r.buf = nil
	r.mu.Unlock()
	if buf != nil && r.backend != nil && r.backend.readBuffers != nil {
		r.backend.readBuffers.Release(buf)
	}
	return nil
}

func (r *s3ChunkReadSeeker) Seek(offset int64, whence int) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	var newOffset int64
	switch whence {
	case io.SeekStart:
		newOffset = offset
	case io.SeekCurrent:
		newOffset = r.offset + offset
	case io.SeekEnd:
		newOffset = r.totalSize + offset
	default:
		return 0, errors.New("invalid whence")
	}

	if newOffset < 0 {
		return 0, errors.New("negative offset")
	}
	r.offset = newOffset
	return r.offset, nil
}

func (r *s3ChunkReadSeeker) contextErr() error {
	if r.ctx != nil {
		return r.ctx.Err()
	}
	return nil
}

func (r *s3ChunkReadSeeker) Read(p []byte) (int, error) {
	if err := r.contextErr(); err != nil {
		return 0, err
	}

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return 0, io.ErrClosedPipe
	}
	off := r.offset
	limitEnd := r.limitEnd
	buf := r.buf
	r.mu.Unlock()

	if off >= r.totalSize {
		return 0, io.EOF
	}
	if buf == nil {
		return 0, io.ErrClosedPipe
	}

	n, err := buf.ReadSomeAt(r.ctx, p, off, limitEnd)
	if n > 0 {
		r.mu.Lock()
		r.offset = off + int64(n)
		r.mu.Unlock()
	}
	return n, err
}

func (r *s3ChunkReadSeeker) ReadAt(p []byte, off int64) (int, error) {
	if err := r.contextErr(); err != nil {
		return 0, err
	}
	if off < 0 {
		return 0, errors.New("negative offset")
	}
	if off >= r.totalSize {
		return 0, io.EOF
	}

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return 0, io.ErrClosedPipe
	}
	limitEnd := r.limitEnd
	buf := r.buf
	r.mu.Unlock()

	if buf == nil {
		return 0, io.ErrClosedPipe
	}
	return buf.ReadFullAt(r.ctx, p, off, limitEnd)
}

func (b *S3StorageBackend) openMonolithicRangeRaw(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	targetKey := b.monolithicKey(key)
	var rangeHeader string
	if length > 0 {
		rangeHeader = fmt.Sprintf("bytes=%d-%d", offset, offset+length-1)
	} else {
		rangeHeader = fmt.Sprintf("bytes=%d-", offset)
	}

	resp, err := b.readClient.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(b.bucket),
		Key:    aws.String(targetKey),
		Range:  aws.String(rangeHeader),
	})
	if err != nil {
		return nil, err
	}
	return resp.Body, nil
}

func (b *S3StorageBackend) openChunkRangeRaw(ctx context.Context, key string, chunkIndex int, offset, length int64) (io.ReadCloser, error) {
	chunkKey := b.chunkKey(key, chunkIndex)
	var rangeHeader string
	if length > 0 {
		rangeHeader = fmt.Sprintf("bytes=%d-%d", offset, offset+length-1)
	} else if offset > 0 {
		rangeHeader = fmt.Sprintf("bytes=%d-", offset)
	}

	input := &s3.GetObjectInput{
		Bucket: aws.String(b.bucket),
		Key:    aws.String(chunkKey),
	}
	if rangeHeader != "" {
		input.Range = aws.String(rangeHeader)
	}

	resp, err := b.readClient.GetObject(ctx, input)
	if err != nil {
		return nil, err
	}
	return resp.Body, nil
}

func (b *S3StorageBackend) OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	rc, err := b.openMonolithicRangeRaw(ctx, key, offset, length)
	if err != nil {
		return nil, recordS3Outcome(err)
	}
	RecordS3Success()
	return rc, nil
}

func (b *S3StorageBackend) HasChunk(ctx context.Context, key string, chunkIndex int) (bool, error) {
	chunkKey := b.chunkKey(key, chunkIndex)
	callCtx, cancel := withBoundedTimeout(ctx, b.controlTimeout())
	defer cancel()
	_, err := b.controlClient.HeadObject(callCtx, &s3.HeadObjectInput{
		Bucket: aws.String(b.bucket),
		Key:    aws.String(chunkKey),
	})
	if err != nil {
		if isS3NotFoundError(err) {
			RecordS3Success()
			return false, nil
		}
		RecordS3Failure(err)
		return false, err
	}
	RecordS3Success()
	return true, nil
}

func (b *S3StorageBackend) OpenChunkRange(ctx context.Context, key string, chunkIndex int, offset, length int64) (io.ReadCloser, error) {
	rc, err := b.openChunkRangeRaw(ctx, key, chunkIndex, offset, length)
	if err != nil {
		return nil, recordS3Outcome(err)
	}
	RecordS3Success()
	return rc, nil
}

func openS3ChunkRangeRaw(ctx context.Context, storage StorageBackend, key string, chunkIndex int, offset, length int64) (io.ReadCloser, error) {
	if s3b := extractS3Backend(storage); s3b != nil {
		return s3b.openChunkRangeRaw(ctx, key, chunkIndex, offset, length)
	}
	if storage == nil {
		return nil, errors.New("storage backend not initialized")
	}
	return storage.OpenChunkRange(ctx, key, chunkIndex, offset, length)
}

func (b *S3StorageBackend) UploadChunk(ctx context.Context, key string, chunkIndex int, r io.Reader, size int64) error {
	chunkKey := b.chunkKey(key, chunkIndex)
	var body io.Reader = r
	if size == 0 {
		body = bytes.NewReader(nil)
	} else if size > 0 {
		if rs, ok := r.(io.ReadSeeker); ok {
			pos, seekErr := rs.Seek(0, io.SeekCurrent)
			if seekErr == nil {
				if endPos, endErr := rs.Seek(0, io.SeekEnd); endErr == nil {
					if _, err := rs.Seek(pos, io.SeekStart); err != nil {
						return err
					}
					avail := endPos - pos
					if avail < size {
						return io.ErrUnexpectedEOF
					}
					if avail == size {
						body = rs
					} else if ra, okAt := r.(io.ReaderAt); okAt {
						body = io.NewSectionReader(ra, pos, size)
					} else {
						body = io.LimitReader(rs, size)
					}
				} else {
					body = rs
				}
			} else {
				body = rs
			}
		} else {
			buf := make([]byte, size)
			if _, err := io.ReadFull(r, buf); err != nil {
				return err
			}
			body = bytes.NewReader(buf)
		}
	}

	putCtx, cancel := withBoundedTimeout(ctx, b.dataTransferTimeout())
	defer cancel()
	_, err := b.writeClient.PutObject(putCtx, &s3.PutObjectInput{
		Bucket:        aws.String(b.bucket),
		Key:           aws.String(chunkKey),
		Body:          body,
		ContentLength: aws.Int64(size),
	})
	return recordS3Outcome(err)
}

func (b *S3StorageBackend) Recompose(ctx context.Context, key string, totalParts int, meta FileMeta) error {
	return b.RecomposeWithProgress(ctx, key, totalParts, meta, commitProgressFromContext(ctx))
}

func formatS3CopySource(bucket, objectKey string) string {
	parts := strings.Split(strings.TrimPrefix(objectKey, "/"), "/")
	for i, seg := range parts {
		parts[i] = url.PathEscape(seg)
	}
	return url.PathEscape(bucket) + "/" + strings.Join(parts, "/")
}

func (b *S3StorageBackend) RecomposeWithProgress(ctx context.Context, key string, totalParts int, meta FileMeta, onProgress CommitProgressFunc) error {
	if totalParts <= 0 {
		return errors.New("cannot recompose with 0 parts")
	}
	return recordS3Outcome(b.recomposeWithProgressInner(ctx, key, totalParts, meta, onProgress))
}

func (b *S3StorageBackend) recomposeWithProgressInner(ctx context.Context, key string, totalParts int, meta FileMeta, onProgress CommitProgressFunc) error {
	if ctx == nil {
		ctx = context.Background()
	}
	overallCtx, overallCancel := withBoundedTimeout(ctx, b.effectiveRecomposeTimeout())
	defer overallCancel()

	report := func(stage string, done, total int) {
		if onProgress != nil {
			onProgress(stage, done, total)
		}
	}

	targetKey := b.monolithicKey(key)
	metaMap := b.metaToMap(meta)

	// 1. CreateMultipartUpload
	createCtx, createCancel := withBoundedTimeout(overallCtx, b.controlTimeout())
	createResp, err := b.controlClient.CreateMultipartUpload(createCtx, &s3.CreateMultipartUploadInput{
		Bucket:   aws.String(b.bucket),
		Key:      aws.String(targetKey),
		Metadata: metaMap,
	})
	createCancel()
	if err != nil {
		return err
	}

	uploadID := createResp.UploadId
	var completedSuccessfully bool
	defer func() {
		if !completedSuccessfully && uploadID != nil && *uploadID != "" {
			// Detach abort cleanup from a canceled/timed-out request context so multipart state never leaks in S3.
			abortCtx, abortCancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer abortCancel()
			_, _ = b.controlClient.AbortMultipartUpload(abortCtx, &s3.AbortMultipartUploadInput{
				Bucket:   aws.String(b.bucket),
				Key:      aws.String(targetKey),
				UploadId: uploadID,
			})
		}
	}()

	completedParts := make([]types.CompletedPart, totalParts)
	chunkKeys := make([]types.ObjectIdentifier, totalParts)
	for i := 0; i < totalParts; i++ {
		chunkKeys[i] = types.ObjectIdentifier{Key: aws.String(b.chunkKey(key, i))}
	}

	report("recomposing", 0, totalParts)

	workers := clampConcurrency(b.recomposeConcurrency, 6)
	if workers > totalParts {
		workers = totalParts
	}

	recomposeCtx, cancelRecompose := context.WithCancel(overallCtx)
	defer cancelRecompose()
	partTimeout := b.partCopyTimeout()

	jobs := make(chan int, totalParts)
	for i := 0; i < totalParts; i++ {
		jobs <- i
	}
	close(jobs)

	var progressMu sync.Mutex
	completedCount := 0
	var errOnce sync.Once
	var firstErr error

	// 2. Parallel UploadPartCopy with per-attempt timeout & jittered retry; each slot writes exclusively
	// to completedParts[i] so CompleteMultipartUpload always receives parts in strict 1..totalParts order.
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := range jobs {
				if recomposeCtx.Err() != nil {
					return
				}

				partNumber := int32(i + 1)
				copySource := formatS3CopySource(b.bucket, aws.ToString(chunkKeys[i].Key))

				var copyResp *s3.UploadPartCopyOutput
				var partErr error
				for attempt := 1; attempt <= 3; attempt++ {
					if recomposeCtx.Err() != nil {
						partErr = recomposeCtx.Err()
						break
					}

					attemptCtx, attemptCancel := withBoundedTimeout(recomposeCtx, partTimeout)
					copyResp, partErr = b.controlClient.UploadPartCopy(attemptCtx, &s3.UploadPartCopyInput{
						Bucket:     aws.String(b.bucket),
						Key:        aws.String(targetKey),
						UploadId:   uploadID,
						PartNumber: aws.Int32(partNumber),
						CopySource: aws.String(copySource),
					})
					attemptCancel()
					if partErr == nil {
						if copyResp == nil || copyResp.CopyPartResult == nil || copyResp.CopyPartResult.ETag == nil {
							partErr = fmt.Errorf("UploadPartCopy returned empty ETag for part %d", partNumber)
						} else {
							break
						}
					}

					if attempt < 3 && recomposeCtx.Err() == nil {
						log.Printf("[S3] UploadPartCopy part %d/%d for %s failed (attempt %d/3): %v; retrying...", partNumber, totalParts, key, attempt, partErr)
						jitter := time.Duration((time.Now().UnixNano()+int64(i*37+workerID*13))%50) * time.Millisecond
						backoff := time.Duration(75*attempt)*time.Millisecond + jitter
						timer := time.NewTimer(backoff)
						select {
						case <-recomposeCtx.Done():
							timer.Stop()
							partErr = recomposeCtx.Err()
							attempt = 3
						case <-timer.C:
						}
					}
				}

				if partErr != nil {
					errOnce.Do(func() {
						firstErr = fmt.Errorf("UploadPartCopy failed for part %d: %w", partNumber, partErr)
						cancelRecompose()
					})
					return
				}

				completedParts[i] = types.CompletedPart{
					PartNumber: aws.Int32(partNumber),
					ETag:       copyResp.CopyPartResult.ETag,
				}
				progressMu.Lock()
				completedCount++
				done := completedCount
				report("recomposing", done, totalParts)
				progressMu.Unlock()
			}
		}(w)
	}
	wg.Wait()

	if firstErr != nil {
		return firstErr
	}
	if overallCtx.Err() != nil {
		return overallCtx.Err()
	}

	deleteBatches := (len(chunkKeys) + s3DeleteBatchSize - 1) / s3DeleteBatchSize
	finalizeTotal := 1 + deleteBatches
	report("finalizing", 0, finalizeTotal)

	// 3. CompleteMultipartUpload
	completeCtx, completeCancel := withBoundedTimeout(overallCtx, b.dataTransferTimeout())
	_, err = b.controlClient.CompleteMultipartUpload(completeCtx, &s3.CompleteMultipartUploadInput{
		Bucket:   aws.String(b.bucket),
		Key:      aws.String(targetKey),
		UploadId: uploadID,
		MultipartUpload: &types.CompletedMultipartUpload{
			Parts: completedParts,
		},
	})
	completeCancel()
	if err != nil {
		return fmt.Errorf("CompleteMultipartUpload failed: %w", err)
	}

	completedSuccessfully = true
	b.clearCachedMeta(key)
	finalizeStep := 1
	report("finalizing", finalizeStep, finalizeTotal)

	// 4. Clean up temporary chunk objects (batched at s3DeleteBatchSize for S3 compatibility)
	cleaned := 0
	cleanupFailed := 0
	var cleanupAPIErr error
	var cleanupKeyErr *types.Error
	for start := 0; start < len(chunkKeys); start += s3DeleteBatchSize {
		end := start + s3DeleteBatchSize
		if end > len(chunkKeys) {
			end = len(chunkKeys)
		}
		d, f, keyErr, apiErr := b.deleteKeyBatchSingle(ctx, chunkKeys[start:end])
		cleaned += d
		cleanupFailed += f
		if apiErr != nil && cleanupAPIErr == nil {
			cleanupAPIErr = apiErr
		}
		if keyErr != nil && cleanupKeyErr == nil {
			cleanupKeyErr = keyErr
		}
		finalizeStep++
		report("finalizing", finalizeStep, finalizeTotal)
	}
	if cleanupAPIErr != nil || cleanupFailed > 0 {
		var cleanErr error
		if cleanupAPIErr != nil {
			cleanErr = cleanupAPIErr
		} else {
			cleanErr = fmt.Errorf("DeleteObjects failed for %d/%d key(s) (first: key=%s code=%s message=%s)",
				cleanupFailed, len(chunkKeys), aws.ToString(cleanupKeyErr.Key), aws.ToString(cleanupKeyErr.Code), aws.ToString(cleanupKeyErr.Message))
		}
		log.Printf("[S3] WARNING: Post-recompose chunk cleanup for %s had errors (deleted %d/%d staged chunk(s)): %v",
			key, cleaned, len(chunkKeys), cleanErr)
	} else if cleaned > 0 {
		log.Printf("[S3] Cleaned up %d staged chunk(s) after recompose for %s", cleaned, key)
	}

	return nil
}

// CommitLocalFile streams localPartPath into vod/<key> (using concurrent multipart UploadPart for > chunkSize files).
func (b *S3StorageBackend) CommitLocalFile(ctx context.Context, key string, localPartPath string, meta FileMeta) error {
	if s3TransferLabelFromContext(ctx) == "Upload" {
		ctx = WithS3TransferLabel(ctx, "Commit")
	}
	return b.UploadFromFile(ctx, key, localPartPath, meta)
}

// UploadFromFile uploads an intact local file directly to S3 vod/<key> in a single pass
// using concurrent multipart UploadPart when larger than S3_CHUNK_SIZE (safe for > 5 GB objects).
func (b *S3StorageBackend) UploadFromFile(ctx context.Context, key string, filePath string, meta FileMeta) error {
	return b.UploadFromFileWithProgress(ctx, key, filePath, meta, commitProgressFromContext(ctx))
}

// UploadFromFileWithProgress streams filePath directly to vod/<key> while reporting CommitProgress updates.
func (b *S3StorageBackend) UploadFromFileWithProgress(ctx context.Context, key string, filePath string, meta FileMeta, onProgress CommitProgressFunc) error {
	f, err := os.Open(filePath)
	if err != nil {
		return err
	}
	defer f.Close()

	stat, err := f.Stat()
	if err != nil {
		return err
	}

	return recordS3Outcome(b.uploadFileWithProgressInner(ctx, key, f, stat.Size(), meta, onProgress))
}

func (b *S3StorageBackend) uploadFileWithProgressInner(ctx context.Context, key string, f *os.File, fileSize int64, meta FileMeta, onProgress CommitProgressFunc) error {
	report := func(stage string, done, total int) {
		if onProgress != nil {
			onProgress(stage, done, total)
		}
	}

	targetKey := b.monolithicKey(key)
	meta.Completed = true
	meta.TotalSize = fileSize
	if meta.LastValidated == 0 {
		meta.LastValidated = time.Now().Unix()
	}

	label := s3TransferLabelFromContext(ctx)
	partSize, isMultipart := CalculateDynamicChunkConfig(fileSize, b.chunkSize)
	totalParts := 1
	if isMultipart && partSize > 0 {
		totalParts = int((fileSize + partSize - 1) / partSize)
	}
	if !isMultipart || fileSize == 0 || partSize <= 0 || totalParts <= 1 {
		report("uploading", 0, 1)
		log.Printf("[S3/%s] Uploading single-object %s (%.2f MB)...", label, targetKey, float64(fileSize)/(1024*1024))
		putCtx, putCancel := withBoundedTimeout(ctx, b.dataTransferTimeout())
		_, err := b.writeClient.PutObject(putCtx, &s3.PutObjectInput{
			Bucket:        aws.String(b.bucket),
			Key:           aws.String(targetKey),
			Body:          f,
			ContentLength: aws.Int64(fileSize),
			Metadata:      b.metaToMap(meta),
		})
		putCancel()
		FadviseDontNeed(f.Fd(), 0, 0)
		if err != nil {
			return err
		}
		b.clearCachedMeta(key)
		report("finalizing", 1, 1)
		log.Printf("[S3/%s] Uploaded single-object %s (%.2f MB)", label, targetKey, float64(fileSize)/(1024*1024))
		return nil
	}

	createCtx, createCancel := withBoundedTimeout(ctx, b.controlTimeout())
	createResp, err := b.controlClient.CreateMultipartUpload(createCtx, &s3.CreateMultipartUploadInput{
		Bucket:   aws.String(b.bucket),
		Key:      aws.String(targetKey),
		Metadata: b.metaToMap(meta),
	})
	createCancel()
	if err != nil {
		return err
	}

	uploadID := createResp.UploadId
	var completedSuccessfully bool
	defer func() {
		if !completedSuccessfully && uploadID != nil && *uploadID != "" {
			abortCtx, abortCancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer abortCancel()
			_, _ = b.controlClient.AbortMultipartUpload(abortCtx, &s3.AbortMultipartUploadInput{
				Bucket:   aws.String(b.bucket),
				Key:      aws.String(targetKey),
				UploadId: uploadID,
			})
		}
	}()

	report("uploading", 0, totalParts)

	completedParts := make([]types.CompletedPart, totalParts)
	workers := clampConcurrency(b.uploadConcurrency, 4)
	if workers > totalParts {
		workers = totalParts
	}
	log.Printf("[S3/%s] Starting multipart upload for %s (%.2f MB, %d parts x %.2f MB, concurrency=%d)",
		label, targetKey, float64(fileSize)/(1024*1024), totalParts, float64(partSize)/(1024*1024), workers)

	if ctx == nil {
		ctx = context.Background()
	}
	uploadCtx, cancelUpload := context.WithCancel(ctx)
	defer cancelUpload()
	partUploadTimeout := b.dataTransferTimeout()

	jobs := make(chan int, totalParts)
	for i := 0; i < totalParts; i++ {
		jobs <- i
	}
	close(jobs)

	var progressMu sync.Mutex
	completedCount := 0
	var errOnce sync.Once
	var firstErr error

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := range jobs {
				if uploadCtx.Err() != nil {
					return
				}

				partOffset := int64(i) * partSize
				partLen := partSize
				if partOffset+partLen > fileSize {
					partLen = fileSize - partOffset
				}
				partNumber := int32(i + 1)

				var upResp *s3.UploadPartOutput
				var partErr error
				for attempt := 1; attempt <= 3; attempt++ {
					if uploadCtx.Err() != nil {
						partErr = uploadCtx.Err()
						break
					}

					sr := io.NewSectionReader(f, partOffset, partLen)
					attemptCtx, attemptCancel := withBoundedTimeout(uploadCtx, partUploadTimeout)
					upResp, partErr = b.writeClient.UploadPart(attemptCtx, &s3.UploadPartInput{
						Bucket:        aws.String(b.bucket),
						Key:           aws.String(targetKey),
						UploadId:      uploadID,
						PartNumber:    aws.Int32(partNumber),
						Body:          sr,
						ContentLength: aws.Int64(partLen),
					})
					attemptCancel()
					if partErr == nil {
						if upResp == nil || upResp.ETag == nil {
							partErr = fmt.Errorf("UploadPart returned empty ETag for part %d", partNumber)
						} else {
							break
						}
					}

					if attempt < 3 && uploadCtx.Err() == nil {
						log.Printf("[S3/%s] UploadPart %d/%d for %s failed (attempt %d/3): %v; retrying...",
							label, partNumber, totalParts, key, attempt, partErr)
						jitter := time.Duration((time.Now().UnixNano()+int64(i*37+workerID*13))%50) * time.Millisecond
						backoff := time.Duration(75*attempt)*time.Millisecond + jitter
						timer := time.NewTimer(backoff)
						select {
						case <-uploadCtx.Done():
							timer.Stop()
							partErr = uploadCtx.Err()
							attempt = 3
						case <-timer.C:
						}
					}
				}

				if partErr != nil {
					errOnce.Do(func() {
						firstErr = fmt.Errorf("UploadPart failed for part %d: %w", partNumber, partErr)
						cancelUpload()
					})
					return
				}

				completedParts[i] = types.CompletedPart{
					PartNumber: aws.Int32(partNumber),
					ETag:       upResp.ETag,
				}
				FadviseDontNeed(f.Fd(), partOffset, partLen)

				progressMu.Lock()
				completedCount++
				done := completedCount
				report("uploading", done, totalParts)
				progressMu.Unlock()
				log.Printf("[S3/%s] Uploaded part %d/%d (%.2f MB) for %s (%d/%d complete)",
					label, partNumber, totalParts, float64(partLen)/(1024*1024), key, done, totalParts)
			}
		}(w)
	}
	wg.Wait()

	if firstErr != nil {
		return firstErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	report("finalizing", 0, 1)
	completeCtx, completeCancel := withBoundedTimeout(ctx, b.dataTransferTimeout())
	_, err = b.controlClient.CompleteMultipartUpload(completeCtx, &s3.CompleteMultipartUploadInput{
		Bucket:   aws.String(b.bucket),
		Key:      aws.String(targetKey),
		UploadId: uploadID,
		MultipartUpload: &types.CompletedMultipartUpload{
			Parts: completedParts,
		},
	})
	completeCancel()
	if err != nil {
		return fmt.Errorf("CompleteMultipartUpload failed: %w", err)
	}

	completedSuccessfully = true
	b.clearCachedMeta(key)
	FadviseDontNeed(f.Fd(), 0, 0)
	report("finalizing", 1, 1)
	log.Printf("[S3/%s] Completed multipart upload for %s (%d parts, %.2f MB)",
		label, targetKey, totalParts, float64(fileSize)/(1024*1024))
	return nil
}

func (b *S3StorageBackend) Delete(ctx context.Context, key string) error {
	if b.readBuffers != nil {
		b.readBuffers.EvictKey(key)
	}
	targetKey := b.monolithicKey(key)
	delCtx, cancel := withBoundedTimeout(ctx, b.controlTimeout())
	_, err := b.controlClient.DeleteObject(delCtx, &s3.DeleteObjectInput{
		Bucket: aws.String(b.bucket),
		Key:    aws.String(targetKey),
	})
	cancel()
	_ = b.DeleteChunks(ctx, key)
	b.clearCachedMeta(key)
	return err
}

func (b *S3StorageBackend) clearCachedMeta(key string) {
	b.mu.Lock()
	if b.metaCache != nil {
		delete(b.metaCache, key)
	}
	b.mu.Unlock()
}

func (b *S3StorageBackend) deleteKeyBatchSingle(ctx context.Context, batch []types.ObjectIdentifier) (deleted int, failed int, firstKeyErr *types.Error, apiErr error) {
	if len(batch) == 0 {
		return 0, 0, nil, nil
	}
	delCtx, cancel := withBoundedTimeout(ctx, b.controlTimeout())
	out, err := b.controlClient.DeleteObjects(delCtx, &s3.DeleteObjectsInput{
		Bucket: aws.String(b.bucket),
		Delete: &types.Delete{
			Objects: batch,
			Quiet:   aws.Bool(true),
		},
	})
	cancel()
	if err != nil {
		return 0, len(batch), nil, err
	}
	if out != nil && len(out.Errors) > 0 {
		failed = len(out.Errors)
		deleted = len(batch) - failed
		if deleted < 0 {
			deleted = 0
		}
		first := out.Errors[0]
		return deleted, failed, &first, nil
	}
	return len(batch), 0, nil, nil
}

func (b *S3StorageBackend) deleteKeyBatch(ctx context.Context, keys []types.ObjectIdentifier) (int, error) {
	var totalDeleted, totalFailed int
	var firstAPIErr error
	var firstKeyErr *types.Error
	for start := 0; start < len(keys); start += s3DeleteBatchSize {
		if ctx != nil && ctx.Err() != nil {
			if firstAPIErr == nil {
				firstAPIErr = ctx.Err()
			}
			break
		}
		end := start + s3DeleteBatchSize
		if end > len(keys) {
			end = len(keys)
		}
		batch := keys[start:end]
		deleted, failed, keyErr, apiErr := b.deleteKeyBatchSingle(ctx, batch)
		if apiErr != nil && (ctx == nil || ctx.Err() == nil) {
			timer := time.NewTimer(250 * time.Millisecond)
			if ctx != nil {
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
					if apiErr == nil {
						apiErr = ctx.Err()
					}
				}
			} else {
				<-timer.C
			}
			if ctx == nil || ctx.Err() == nil {
				deleted, failed, keyErr, apiErr = b.deleteKeyBatchSingle(ctx, batch)
			}
		}
		totalDeleted += deleted
		totalFailed += failed
		if apiErr != nil && firstAPIErr == nil {
			firstAPIErr = apiErr
		}
		if keyErr != nil && firstKeyErr == nil {
			firstKeyErr = keyErr
		}
	}
	if firstAPIErr != nil {
		return totalDeleted, firstAPIErr
	}
	if totalFailed > 0 {
		return totalDeleted, fmt.Errorf("DeleteObjects failed for %d/%d key(s) (first: key=%s code=%s message=%s)",
			totalFailed, len(keys), aws.ToString(firstKeyErr.Key), aws.ToString(firstKeyErr.Code), aws.ToString(firstKeyErr.Message))
	}
	return totalDeleted, nil
}

// DeleteChunks deletes all uploaded temporary staging chunks for a single key under chunks/<key>/.
func (b *S3StorageBackend) DeleteChunks(ctx context.Context, key string) error {
	if key == "" {
		return nil
	}
	if !IsS3Healthy() {
		return ErrStorageCircuitOpen
	}
	prefix := fmt.Sprintf("chunks/%s/", key)
	paginator := s3.NewListObjectsV2Paginator(b.controlClient, &s3.ListObjectsV2Input{
		Bucket: aws.String(b.bucket),
		Prefix: aws.String(prefix),
	})

	var toDelete []types.ObjectIdentifier
	for paginator.HasMorePages() {
		pageCtx, pageCancel := withBoundedTimeout(ctx, b.controlTimeout())
		page, err := paginator.NextPage(pageCtx)
		pageCancel()
		if err != nil {
			if ctx.Err() == nil {
				return recordS3Outcome(err)
			}
			return err
		}
		for _, obj := range page.Contents {
			if obj.Key != nil {
				toDelete = append(toDelete, types.ObjectIdentifier{Key: obj.Key})
			}
		}
	}
	if len(toDelete) == 0 {
		return nil
	}
	deleted, err := b.deleteKeyBatch(ctx, toDelete)
	if err != nil {
		if ctx.Err() == nil {
			_ = recordS3Outcome(err)
		}
		log.Printf("[S3] DeleteChunks failed for %s (deleted %d/%d staged chunk(s)): %v", key, deleted, len(toDelete), err)
		return err
	}
	log.Printf("[S3] Deleted %d staged chunk(s) for %s", deleted, key)
	return nil
}

// SweepStaleChunks removes orphaned staging chunk objects older than maxAge (default 24h).
func (b *S3StorageBackend) SweepStaleChunks(ctx context.Context, maxAge time.Duration) (int, error) {
	if maxAge <= 0 {
		maxAge = 24 * time.Hour
	}
	if !IsS3Healthy() {
		return 0, ErrStorageCircuitOpen
	}

	const prefix = "chunks/"
	paginator := s3.NewListObjectsV2Paginator(b.controlClient, &s3.ListObjectsV2Input{
		Bucket: aws.String(b.bucket),
		Prefix: aws.String(prefix),
	})

	now := time.Now()
	var toDelete []types.ObjectIdentifier
	for paginator.HasMorePages() {
		pageCtx, pageCancel := withBoundedTimeout(ctx, b.controlTimeout())
		page, err := paginator.NextPage(pageCtx)
		pageCancel()
		if err != nil {
			return 0, err
		}
		for _, obj := range page.Contents {
			if obj.Key == nil || obj.LastModified == nil {
				continue
			}
			fullKey := *obj.Key
			rel := strings.TrimPrefix(fullKey, prefix)
			if idx := strings.LastIndex(rel, "/chunk_"); idx > 0 {
				assetKey := rel[:idx]
				if GlobalRegistry != nil && GlobalRegistry.IsKeyInUse(assetKey) {
					continue
				}
				if cacheIdx := getGlobalCacheIndex(); cacheIdx != nil && cacheIdx.IsPendingRecompose(assetKey) {
					continue
				}
			}
			if now.Sub(aws.ToTime(obj.LastModified)) >= maxAge {
				toDelete = append(toDelete, types.ObjectIdentifier{Key: aws.String(fullKey)})
			}
		}
	}
	var deleted int
	var chunkErr error
	if len(toDelete) > 0 {
		deleted, chunkErr = b.deleteKeyBatch(ctx, toDelete)
	}
	aborted, mpuErr := b.sweepStaleMultipartUploads(ctx, maxAge)
	if chunkErr != nil {
		return deleted + aborted, chunkErr
	}
	return deleted + aborted, mpuErr
}

func (b *S3StorageBackend) sweepStaleMultipartUploads(ctx context.Context, maxAge time.Duration) (int, error) {
	if !IsS3Healthy() {
		return 0, ErrStorageCircuitOpen
	}
	if maxAge <= 0 {
		maxAge = 24 * time.Hour
	}

	const prefix = "vod/"
	paginator := s3.NewListMultipartUploadsPaginator(b.controlClient, &s3.ListMultipartUploadsInput{
		Bucket: aws.String(b.bucket),
		Prefix: aws.String(prefix),
	})

	now := time.Now()
	aborted := 0
	var firstErr error
	for paginator.HasMorePages() {
		pageCtx, pageCancel := withBoundedTimeout(ctx, b.controlTimeout())
		page, err := paginator.NextPage(pageCtx)
		pageCancel()
		if err != nil {
			if isS3NotImplementedError(err) {
				log.Printf("[S3] Skipping stale multipart upload sweep (provider returned unsupported): %v", err)
				return aborted, nil
			}
			if ctx.Err() == nil {
				RecordS3Failure(err)
			}
			if firstErr == nil {
				firstErr = err
			}
			return aborted, firstErr
		}

		for _, u := range page.Uploads {
			fullKey := aws.ToString(u.Key)
			uploadID := aws.ToString(u.UploadId)
			assetKey := strings.TrimPrefix(fullKey, prefix)
			if assetKey == "" || uploadID == "" || u.Initiated == nil {
				continue
			}
			if now.Sub(aws.ToTime(u.Initiated)) < maxAge {
				continue
			}
			if GlobalRegistry != nil && GlobalRegistry.IsKeyInUse(assetKey) {
				continue
			}
			if demoter := getGlobalHybridDemoter(); demoter != nil && demoter.HasActiveTransfer(assetKey) {
				continue
			}

			abortCtx, abortCancel := withBoundedTimeout(ctx, b.controlTimeout())
			_, abortErr := b.controlClient.AbortMultipartUpload(abortCtx, &s3.AbortMultipartUploadInput{
				Bucket:   aws.String(b.bucket),
				Key:      aws.String(fullKey),
				UploadId: aws.String(uploadID),
			})
			abortCancel()
			if abortErr != nil {
				if isS3NotFoundError(abortErr) {
					continue
				}
				if ctx.Err() == nil {
					RecordS3Failure(abortErr)
				}
				if firstErr == nil {
					firstErr = abortErr
				}
				continue
			}
			aborted++
		}
	}

	if aborted > 0 {
		log.Printf("[S3] Aborted %d stale incomplete multipart upload(s) (>%s old)", aborted, maxAge)
	}
	return aborted, firstErr
}

// UpdateMetadata records updated S3 metadata locally in memory and host-local CacheIndex,
// avoiding slow/5GB-capped S3 CopyObject self-copies.
func (b *S3StorageBackend) UpdateMetadata(ctx context.Context, key string, meta FileMeta) error {
	b.mu.Lock()
	if b.metaCache == nil {
		b.metaCache = make(map[string]FileMeta)
	}
	b.metaCache[key] = meta
	b.mu.Unlock()

	if idx := getGlobalCacheIndex(); idx != nil {
		idx.RecordValidation(key, meta, IndexTierS3)
	}
	return nil
}

func (b *S3StorageBackend) List(ctx context.Context) ([]StorageObjectInfo, error) {
	const prefix = "vod/"
	paginator := s3.NewListObjectsV2Paginator(b.controlClient, &s3.ListObjectsV2Input{
		Bucket: aws.String(b.bucket),
		Prefix: aws.String(prefix),
	})

	var result []StorageObjectInfo
	for paginator.HasMorePages() {
		pageCtx, pageCancel := withBoundedTimeout(ctx, b.controlTimeout())
		page, err := paginator.NextPage(pageCtx)
		pageCancel()
		if err != nil {
			return nil, err
		}
		for _, obj := range page.Contents {
			fullKey := aws.ToString(obj.Key)
			key := strings.TrimPrefix(fullKey, prefix)
			if key == "" {
				continue
			}
			result = append(result, StorageObjectInfo{
				Key:          key,
				Size:         aws.ToInt64(obj.Size),
				LastModified: aws.ToTime(obj.LastModified),
			})
		}
	}
	return result, nil
}
