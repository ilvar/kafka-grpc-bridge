package filter

import (
	"fmt"
	"regexp"
)

type TopicFilter interface {
	Matches(topic string) bool
}

type AllFilter struct{}

func (AllFilter) Matches(string) bool { return true }

type ExactFilter struct {
	topics map[string]struct{}
}

func (f *ExactFilter) Matches(topic string) bool {
	_, ok := f.topics[topic]
	return ok
}

type RegexFilter struct {
	patterns []*regexp.Regexp
}

func (f *RegexFilter) Matches(topic string) bool {
	for _, p := range f.patterns {
		if p.MatchString(topic) {
			return true
		}
	}
	return false
}

func NewFilter(mode string, topics []string, patterns []string) (TopicFilter, error) {
	switch mode {
	case "all", "":
		return AllFilter{}, nil
	case "exact":
		m := make(map[string]struct{}, len(topics))
		for _, t := range topics {
			m[t] = struct{}{}
		}
		return &ExactFilter{topics: m}, nil
	case "regex":
		compiled := make([]*regexp.Regexp, 0, len(patterns))
		for _, p := range patterns {
			re, err := regexp.Compile(p)
			if err != nil {
				return nil, fmt.Errorf("compile pattern %q: %w", p, err)
			}
			compiled = append(compiled, re)
		}
		return &RegexFilter{patterns: compiled}, nil
	default:
		return nil, fmt.Errorf("unknown filter mode: %q", mode)
	}
}
