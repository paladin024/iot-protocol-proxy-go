package router

import (
	"strings"
)

// topicMatcher MQTT主题匹配器
// 支持 MQTT 通配符: + (单级) 和 # (多级)
type topicMatcher struct {
	pattern string
	parts   []string
}

// newTopicMatcher 创建主题匹配器
func newTopicMatcher(pattern string) *topicMatcher {
	return &topicMatcher{
		pattern: pattern,
		parts:   strings.Split(pattern, "/"),
	}
}

// Match 检查主题是否匹配模式
func (m *topicMatcher) Match(topic string) bool {
	if m.pattern == "#" || m.pattern == "" {
		return true
	}

	topicParts := strings.Split(topic, "/")

	return m.matchParts(topicParts, m.parts)
}

// matchParts 递归匹配主题部分
func (m *topicMatcher) matchParts(topicParts, patternParts []string) bool {
	for i := 0; i < len(patternParts); i++ {
		// 检查是否到达模式末尾但主题还有剩余
		if i >= len(topicParts) {
			return false
		}

		patternPart := patternParts[i]
		topicPart := topicParts[i]

		switch patternPart {
		case "+":
			// 单级通配符，匹配任意单级
			continue

		case "#":
			// 多级通配符，匹配剩余所有级别
			return true

		default:
			// 精确匹配
			if patternPart != topicPart {
				return false
			}
		}
	}

	// 模式已匹配完，检查主题是否也已匹配完
	return len(topicParts) == len(patternParts)
}

// ValidateTopic 验证主题格式
func ValidateTopic(topic string) bool {
	if topic == "" {
		return false
	}

	// 检查通配符位置
	parts := strings.Split(topic, "/")
	for i, part := range parts {
		if part == "+" {
			continue // 单级通配符有效
		}
		if part == "#" {
			// 多级通配符只能在末尾
			if i != len(parts)-1 {
				return false
			}
		}
	}

	return true
}

// ValidateTopicFilter 验证主题过滤器格式
func ValidateTopicFilter(filter string) bool {
	if filter == "" || filter == "#" {
		return true
	}

	parts := strings.Split(filter, "/")
	for i, part := range parts {
		if part == "+" {
			continue
		}
		if part == "#" {
			if i != len(parts)-1 {
				return false
			}
		}
		// 检查是否包含非法字符
		if strings.ContainsAny(part, "+#") {
			return false
		}
	}

	return true
}
