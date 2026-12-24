package types

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
)

// SyncRule defines a single source -> target synchronization rule with optional
// tag regex filters and optional destination pruning.
type SyncRule struct {
	Source  string   `json:"-" yaml:"-"`
	Target  string   `json:"target" yaml:"target"`
	Include []string `json:"include,omitempty" yaml:"include,omitempty"`
	Exclude []string `json:"exclude,omitempty" yaml:"exclude,omitempty"`
	Prune   bool     `json:"prune,omitempty" yaml:"prune,omitempty"`

	includeRe []*regexp.Regexp
	excludeRe []*regexp.Regexp
}

// Compile validates and compiles include/exclude regular expressions.
func (r *SyncRule) Compile() error {
	r.includeRe = make([]*regexp.Regexp, 0, len(r.Include))
	for _, expr := range r.Include {
		re, err := regexp.Compile(expr)
		if err != nil {
			return fmt.Errorf("invalid include regex %q for %s -> %s: %w", expr, r.Source, r.Target, err)
		}
		r.includeRe = append(r.includeRe, re)
	}

	r.excludeRe = make([]*regexp.Regexp, 0, len(r.Exclude))
	for _, expr := range r.Exclude {
		re, err := regexp.Compile(expr)
		if err != nil {
			return fmt.Errorf("invalid exclude regex %q for %s -> %s: %w", expr, r.Source, r.Target, err)
		}
		r.excludeRe = append(r.excludeRe, re)
	}
	return nil
}

// MatchTag reports whether tag satisfies the rule's include/exclude filters.
func (r *SyncRule) MatchTag(tag string) bool {
	if len(r.includeRe) > 0 {
		matched := false
		for _, re := range r.includeRe {
			if re.MatchString(tag) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	for _, re := range r.excludeRe {
		if re.MatchString(tag) {
			return false
		}
	}
	return true
}

// ParseSyncRules parses the backward-compatible images map into normalized SyncRules.
// Supported value formats for each source key:
//   - string: "dst"
//   - []string: ["dst1", "dst2"]
//   - object: { target: "dst", include: [...], exclude: [...], prune: true }
//   - []object (or mixed string/object array)
func ParseSyncRules(raw map[string]interface{}) ([]SyncRule, error) {
	if raw == nil {
		return nil, fmt.Errorf("image list is empty")
	}

	var rules []SyncRule
	for source, val := range raw {
		source = strings.TrimSpace(source)
		if source == "" {
			return nil, fmt.Errorf("source image should not be empty")
		}
		parsed, err := parseRuleValue(source, val)
		if err != nil {
			return nil, err
		}
		rules = append(rules, parsed...)
	}
	return rules, nil
}

func parseRuleValue(source string, val interface{}) ([]SyncRule, error) {
	switch v := val.(type) {
	case string:
		rule := SyncRule{Source: source, Target: strings.TrimSpace(v)}
		if rule.Target == "" {
			return nil, fmt.Errorf("target image for %s should not be empty", source)
		}
		return []SyncRule{rule}, nil

	case []string:
		res := make([]SyncRule, 0, len(v))
		for _, item := range v {
			target := strings.TrimSpace(item)
			if target == "" {
				return nil, fmt.Errorf("target image for %s should not be empty", source)
			}
			res = append(res, SyncRule{Source: source, Target: target})
		}
		return res, nil

	case []interface{}:
		res := make([]SyncRule, 0, len(v))
		for _, elem := range v {
			sub, err := parseRuleValue(source, elem)
			if err != nil {
				return nil, err
			}
			res = append(res, sub...)
		}
		return res, nil

	case map[string]interface{}:
		return decodeRuleObject(source, v)

	case map[interface{}]interface{}:
		normalized := make(map[string]interface{}, len(v))
		for mk, mv := range v {
			normalized[fmt.Sprint(mk)] = mv
		}
		return decodeRuleObject(source, normalized)

	default:
		return nil, fmt.Errorf("unsupported rule format %T for source %s", val, source)
	}
}

func decodeRuleObject(source string, obj map[string]interface{}) ([]SyncRule, error) {
	rawJSON, err := json.Marshal(obj)
	if err != nil {
		return nil, fmt.Errorf("marshal rule object for %s: %w", source, err)
	}
	var rule SyncRule
	if err := json.Unmarshal(rawJSON, &rule); err != nil {
		return nil, fmt.Errorf("decode rule object for %s: %w", source, err)
	}
	rule.Source = source
	rule.Target = strings.TrimSpace(rule.Target)
	if rule.Target == "" {
		return nil, fmt.Errorf("rule object for %s requires non-empty 'target'", source)
	}
	if err := rule.Compile(); err != nil {
		return nil, err
	}
	return []SyncRule{rule}, nil
}
