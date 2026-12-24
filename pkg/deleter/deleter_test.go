package deleter

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestTencentTCRPersonalDeleterSuccess(t *testing.T) {
	var gotAction, gotVersion, gotRegion, gotAuth string
	var gotBody struct {
		RepoName string `json:"RepoName"`
		Tag      string `json:"Tag"`
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAction = r.Header.Get("X-TC-Action")
		gotVersion = r.Header.Get("X-TC-Version")
		gotRegion = r.Header.Get("X-TC-Region")
		gotAuth = r.Header.Get("Authorization")
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"Response":{"RequestId":"req-123"}}`))
	}))
	defer srv.Close()

	del, err := New(tcrDriverName, Config{
		Registry: "ccr.ccs.tencentyun.com",
		Extra: map[string]string{
			"secret_id":  "AKIDTEST",
			"secret_key": "SECRETKEYTEST",
			"region":     "ap-guangzhou",
			"endpoint":   srv.URL,
		},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	del.(*tencentTCRPersonalDeleter).nowFunc = func() time.Time {
		return time.Date(2026, 12, 24, 18, 0, 0, 0, time.UTC)
	}

	if err := del.DeleteTag(context.Background(), "ccr.ccs.tencentyun.com", "pterodactyl/yolks", "java_8"); err != nil {
		t.Fatalf("DeleteTag failed: %v", err)
	}

	if gotAction != "DeleteImagePersonal" || gotVersion != "2019-09-24" || gotRegion != "ap-guangzhou" {
		t.Fatalf("unexpected headers: action=%s version=%s region=%s", gotAction, gotVersion, gotRegion)
	}
	if !strings.HasPrefix(gotAuth, "TC3-HMAC-SHA256 Credential=AKIDTEST/2026-12-24/tcr/tc3_request, SignedHeaders=content-type;host;x-tc-action, Signature=") {
		t.Fatalf("unexpected authorization header: %s", gotAuth)
	}
	if gotBody.RepoName != "pterodactyl/yolks" || gotBody.Tag != "java_8" {
		t.Fatalf("unexpected request body: %+v", gotBody)
	}
}

func TestTencentTCRPersonalDeleterAPIError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"Response":{"Error":{"Code":"ResourceNotFound","Message":"tag not found"},"RequestId":"req-err"}}`))
	}))
	defer srv.Close()

	del, err := New(tcrDriverName, Config{
		Extra: map[string]string{
			"secret_id":  "AKID",
			"secret_key": "KEY",
			"endpoint":   srv.URL,
		},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	err = del.DeleteTag(context.Background(), "ccr.ccs.tencentyun.com", "pterodactyl/yolks", "missing")
	if err == nil || !strings.Contains(err.Error(), "ResourceNotFound") {
		t.Fatalf("expected ResourceNotFound error, got %v", err)
	}
}

func TestDriverRegistryDefaultsAndUnknown(t *testing.T) {
	d, err := New("", Config{})
	if err != nil || d.Name() != DefaultDriverName {
		t.Fatalf("expected default driver %s, got %v err=%v", DefaultDriverName, d, err)
	}
	if _, err := New("nonexistent", Config{}); err == nil {
		t.Fatalf("expected error for unknown driver")
	}
}
