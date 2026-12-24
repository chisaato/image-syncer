package types

import (
	"testing"

	"gopkg.in/yaml.v3"
)

func TestParseSyncRulesAllFormats(t *testing.T) {
	rawYAML := `
teddysun/kms:latest: ccr.ccs.tencentyun.com/karasu/sync:kms
ghcr.io/pterodactyl/yolks:
  target: ccr.ccs.tencentyun.com/pterodactyl/yolks
  include: ["^(java|nodejs)_.*"]
  exclude: [".*-eol$"]
  prune: true
ghcr.io/parkervcp/yolks:
  - target: ccr.ccs.tencentyun.com/pterodactyl/yolks-java
    include: ["^java_.*"]
    prune: true
  - target: ccr.ccs.tencentyun.com/pterodactyl/yolks-other
    exclude: ["^java_.*"]
    prune: false
`
	var raw map[string]interface{}
	if err := yaml.Unmarshal([]byte(rawYAML), &raw); err != nil {
		t.Fatalf("yaml unmarshal failed: %v", err)
	}

	rules, err := ParseSyncRules(raw)
	if err != nil {
		t.Fatalf("ParseSyncRules failed: %v", err)
	}
	if len(rules) != 4 {
		t.Fatalf("expected 4 rules, got %d: %+v", len(rules), rules)
	}

	byTarget := make(map[string]SyncRule, len(rules))
	for _, r := range rules {
		byTarget[r.Target] = r
	}

	kms := byTarget["ccr.ccs.tencentyun.com/karasu/sync:kms"]
	if kms.Prune || kms.Source != "teddysun/kms:latest" {
		t.Fatalf("unexpected kms rule: %+v", kms)
	}

	yolks := byTarget["ccr.ccs.tencentyun.com/pterodactyl/yolks"]
	if !yolks.Prune || !yolks.MatchTag("java_21") || yolks.MatchTag("java_8-eol") || yolks.MatchTag("python_3.12") {
		t.Fatalf("unexpected yolks filter behavior: %+v", yolks)
	}

	pJava := byTarget["ccr.ccs.tencentyun.com/pterodactyl/yolks-java"]
	pOther := byTarget["ccr.ccs.tencentyun.com/pterodactyl/yolks-other"]
	if !pJava.Prune || !pJava.MatchTag("java_17") || pJava.MatchTag("nodejs_20") {
		t.Fatalf("unexpected yolks-java rule: %+v", pJava)
	}
	if pOther.Prune || pOther.MatchTag("java_17") || !pOther.MatchTag("nodejs_20") {
		t.Fatalf("unexpected yolks-other rule: %+v", pOther)
	}
}

func TestParseSyncRulesInvalidRegex(t *testing.T) {
	raw := map[string]interface{}{
		"ghcr.io/a/b": map[string]interface{}{
			"target":  "ccr.ccs.tencentyun.com/ns/b",
			"include": []string{"[unclosed"},
		},
	}
	if _, err := ParseSyncRules(raw); err == nil {
		t.Fatalf("expected error for invalid regex")
	}
}
