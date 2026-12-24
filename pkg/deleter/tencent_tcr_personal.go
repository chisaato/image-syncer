package deleter

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	tcrDriverName         = "tencent-tcr-personal"
	tcrDefaultHost        = "tcr.tencentcloudapi.com"
	tcrDefaultRegion      = "ap-guangzhou"
	tcrServiceName        = "tcr"
	tcrAPIVersion         = "2019-09-24"
	tcrDeleteAction       = "DeleteImagePersonal"
	tcrRequestTimeout     = 30 * time.Second
	tcrDefaultQPS         = 10.0
	tcrDefaultMaxRetries  = 4
	tcrDefaultBaseBackoff = 500 * time.Millisecond
)

type tencentTCRPersonalDeleter struct {
	secretID    string
	secretKey   string
	region      string
	endpoint    string
	host        string
	client      *http.Client
	minInterval time.Duration
	maxRetries  int
	baseBackoff time.Duration
	mu          sync.Mutex
	nextAllowed time.Time
	nowFunc     func() time.Time
	sleepFunc   func(context.Context, time.Duration) error
}

func init() {
	Register(tcrDriverName, newTencentTCRPersonalDeleter)
}

func newTencentTCRPersonalDeleter(cfg Config) (TagDeleter, error) {
	secretID := strings.TrimSpace(cfg.Extra["secret_id"])
	if secretID == "" {
		secretID = strings.TrimSpace(os.Getenv("TENCENTCLOUD_SECRET_ID"))
	}
	secretKey := strings.TrimSpace(cfg.Extra["secret_key"])
	if secretKey == "" {
		secretKey = strings.TrimSpace(os.Getenv("TENCENTCLOUD_SECRET_KEY"))
	}
	if secretID == "" || secretKey == "" {
		return nil, fmt.Errorf("%s deleter requires secret_id and secret_key (via deleter_config or TENCENTCLOUD_SECRET_ID/TENCENTCLOUD_SECRET_KEY)", tcrDriverName)
	}

	region := strings.TrimSpace(cfg.Extra["region"])
	if region == "" {
		region = strings.TrimSpace(os.Getenv("TENCENTCLOUD_REGION"))
	}
	if region == "" {
		region = tcrDefaultRegion
	}

	endpoint := strings.TrimSpace(cfg.Extra["endpoint"])
	host := tcrDefaultHost
	if endpoint == "" {
		endpoint = "https://" + tcrDefaultHost
	} else {
		trimmed := strings.TrimPrefix(strings.TrimPrefix(endpoint, "https://"), "http://")
		if idx := strings.IndexByte(trimmed, '/'); idx >= 0 {
			trimmed = trimmed[:idx]
		}
		if trimmed != "" {
			host = trimmed
		}
	}

	qps := tcrDefaultQPS
	if rawQPS := strings.TrimSpace(cfg.Extra["qps"]); rawQPS != "" {
		parsed, err := strconv.ParseFloat(rawQPS, 64)
		if err != nil || parsed < 0 {
			return nil, fmt.Errorf("%s deleter invalid qps %q", tcrDriverName, rawQPS)
		}
		qps = parsed
	} else if rawQPS := strings.TrimSpace(os.Getenv("TENCENTCLOUD_TCR_QPS")); rawQPS != "" {
		parsed, err := strconv.ParseFloat(rawQPS, 64)
		if err != nil || parsed < 0 {
			return nil, fmt.Errorf("%s deleter invalid TENCENTCLOUD_TCR_QPS %q", tcrDriverName, rawQPS)
		}
		qps = parsed
	}

	var minInterval time.Duration
	if qps > 0 {
		minInterval = time.Duration(float64(time.Second) / qps)
	}

	maxRetries := tcrDefaultMaxRetries
	if rawRetries := strings.TrimSpace(cfg.Extra["max_retries"]); rawRetries != "" {
		parsed, err := strconv.Atoi(rawRetries)
		if err != nil || parsed < 0 {
			return nil, fmt.Errorf("%s deleter invalid max_retries %q", tcrDriverName, rawRetries)
		}
		maxRetries = parsed
	}

	return &tencentTCRPersonalDeleter{
		secretID:    secretID,
		secretKey:   secretKey,
		region:      region,
		endpoint:    endpoint,
		host:        host,
		client:      &http.Client{Timeout: tcrRequestTimeout},
		minInterval: minInterval,
		maxRetries:  maxRetries,
		baseBackoff: tcrDefaultBaseBackoff,
		nowFunc:     time.Now,
		sleepFunc:   sleepContext,
	}, nil
}

func (d *tencentTCRPersonalDeleter) Name() string {
	return tcrDriverName
}

func (d *tencentTCRPersonalDeleter) waitRateLimit(ctx context.Context) error {
	if d.minInterval <= 0 {
		return nil
	}
	d.mu.Lock()
	now := d.nowFunc()
	var wait time.Duration
	if d.nextAllowed.After(now) {
		wait = d.nextAllowed.Sub(now)
		d.nextAllowed = d.nextAllowed.Add(d.minInterval)
	} else {
		d.nextAllowed = now.Add(d.minInterval)
	}
	d.mu.Unlock()

	if wait > 0 {
		return d.sleepFunc(ctx, wait)
	}
	return nil
}

func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func isRetryableTCRErrorCode(code string) bool {
	return code == "RequestLimitExceeded" ||
		strings.HasPrefix(code, "RequestLimitExceeded.") ||
		code == "InternalError" ||
		strings.HasPrefix(code, "InternalError.")
}

func isRetryableHTTPStatus(statusCode int) bool {
	return statusCode == http.StatusTooManyRequests ||
		statusCode == http.StatusInternalServerError ||
		statusCode == http.StatusBadGateway ||
		statusCode == http.StatusServiceUnavailable ||
		statusCode == http.StatusGatewayTimeout
}

func (d *tencentTCRPersonalDeleter) DeleteTag(ctx context.Context, registry, repository, tag string) error {
	payloadBytes, err := json.Marshal(struct {
		RepoName string `json:"RepoName"`
		Tag      string `json:"Tag"`
	}{
		RepoName: strings.TrimPrefix(repository, "/"),
		Tag:      tag,
	})
	if err != nil {
		return fmt.Errorf("%s marshal request: %w", tcrDriverName, err)
	}

	var lastErr error
	for attempt := 0; attempt <= d.maxRetries; attempt++ {
		if err := d.waitRateLimit(ctx); err != nil {
			return err
		}

		retryable, err := d.deleteTagOnce(ctx, repository, tag, payloadBytes)
		if err == nil {
			return nil
		}
		lastErr = err
		if !retryable || attempt == d.maxRetries {
			return err
		}

		backoff := d.baseBackoff << attempt
		if err := d.sleepFunc(ctx, backoff); err != nil {
			return fmt.Errorf("%s retry aborted: %w (last error: %v)", tcrDriverName, err, lastErr)
		}
	}
	return lastErr
}

func (d *tencentTCRPersonalDeleter) deleteTagOnce(ctx context.Context, repository, tag string, payloadBytes []byte) (bool, error) {
	now := d.nowFunc().UTC()
	timestamp := strconv.FormatInt(now.Unix(), 10)
	date := now.Format("2006-01-02")

	authorization := signTC3(d.secretID, d.secretKey, d.host, tcrServiceName, date, timestamp, payloadBytes)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.endpoint, bytes.NewReader(payloadBytes))
	if err != nil {
		return false, fmt.Errorf("%s create request: %w", tcrDriverName, err)
	}
	req.Host = d.host
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	req.Header.Set("Authorization", authorization)
	req.Header.Set("X-TC-Action", tcrDeleteAction)
	req.Header.Set("X-TC-Version", tcrAPIVersion)
	req.Header.Set("X-TC-Timestamp", timestamp)
	req.Header.Set("X-TC-Region", d.region)

	resp, err := d.client.Do(req)
	if err != nil {
		return ctx.Err() == nil, fmt.Errorf("%s request failed for %s:%s: %w", tcrDriverName, repository, tag, err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return ctx.Err() == nil, fmt.Errorf("%s read response: %w", tcrDriverName, err)
	}
	if resp.StatusCode != http.StatusOK {
		return isRetryableHTTPStatus(resp.StatusCode), fmt.Errorf("%s HTTP %d for %s:%s: %s", tcrDriverName, resp.StatusCode, repository, tag, strings.TrimSpace(string(body)))
	}

	var apiResp struct {
		Response struct {
			Error *struct {
				Code    string `json:"Code"`
				Message string `json:"Message"`
			} `json:"Error"`
			RequestId string `json:"RequestId"`
		} `json:"Response"`
	}
	if err := json.Unmarshal(body, &apiResp); err != nil {
		return false, fmt.Errorf("%s parse response: %w", tcrDriverName, err)
	}
	if apiResp.Response.Error != nil {
		return isRetryableTCRErrorCode(apiResp.Response.Error.Code), fmt.Errorf("%s API error %s: %s (request_id=%s)",
			tcrDriverName, apiResp.Response.Error.Code, apiResp.Response.Error.Message, apiResp.Response.RequestId)
	}
	return false, nil
}

func signTC3(secretID, secretKey, host, service, date, timestamp string, payload []byte) string {
	hashedPayload := sha256Hex(payload)
	canonicalHeaders := fmt.Sprintf("content-type:application/json; charset=utf-8\nhost:%s\nx-tc-action:%s\n",
		strings.ToLower(host), strings.ToLower(tcrDeleteAction))
	signedHeaders := "content-type;host;x-tc-action"
	canonicalRequest := strings.Join([]string{
		http.MethodPost,
		"/",
		"",
		canonicalHeaders,
		signedHeaders,
		hashedPayload,
	}, "\n")

	credentialScope := fmt.Sprintf("%s/%s/tc3_request", date, service)
	stringToSign := strings.Join([]string{
		"TC3-HMAC-SHA256",
		timestamp,
		credentialScope,
		sha256Hex([]byte(canonicalRequest)),
	}, "\n")

	secretDate := hmacSHA256([]byte("TC3"+secretKey), date)
	secretService := hmacSHA256(secretDate, service)
	secretSigning := hmacSHA256(secretService, "tc3_request")
	signature := hex.EncodeToString(hmacSHA256(secretSigning, stringToSign))

	return fmt.Sprintf("TC3-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		secretID, credentialScope, signedHeaders, signature)
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(data))
	return mac.Sum(nil)
}
