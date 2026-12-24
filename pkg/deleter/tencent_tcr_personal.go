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
	"time"
)

const (
	tcrDriverName     = "tencent-tcr-personal"
	tcrDefaultHost    = "tcr.tencentcloudapi.com"
	tcrDefaultRegion  = "ap-guangzhou"
	tcrServiceName    = "tcr"
	tcrAPIVersion     = "2019-09-24"
	tcrDeleteAction   = "DeleteImagePersonal"
	tcrRequestTimeout = 30 * time.Second
)

type tencentTCRPersonalDeleter struct {
	secretID  string
	secretKey string
	region    string
	endpoint  string
	host      string
	client    *http.Client
	nowFunc   func() time.Time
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

	return &tencentTCRPersonalDeleter{
		secretID:  secretID,
		secretKey: secretKey,
		region:    region,
		endpoint:  endpoint,
		host:      host,
		client:    &http.Client{Timeout: tcrRequestTimeout},
		nowFunc:   time.Now,
	}, nil
}

func (d *tencentTCRPersonalDeleter) Name() string {
	return tcrDriverName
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

	now := d.nowFunc().UTC()
	timestamp := strconv.FormatInt(now.Unix(), 10)
	date := now.Format("2006-01-02")

	authorization := signTC3(d.secretID, d.secretKey, d.host, tcrServiceName, date, timestamp, payloadBytes)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.endpoint, bytes.NewReader(payloadBytes))
	if err != nil {
		return fmt.Errorf("%s create request: %w", tcrDriverName, err)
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
		return fmt.Errorf("%s request failed for %s:%s: %w", tcrDriverName, repository, tag, err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("%s read response: %w", tcrDriverName, err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s HTTP %d for %s:%s: %s", tcrDriverName, resp.StatusCode, repository, tag, strings.TrimSpace(string(body)))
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
		return fmt.Errorf("%s parse response: %w", tcrDriverName, err)
	}
	if apiResp.Response.Error != nil {
		return fmt.Errorf("%s API error %s: %s (request_id=%s)",
			tcrDriverName, apiResp.Response.Error.Code, apiResp.Response.Error.Message, apiResp.Response.RequestId)
	}
	return nil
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
