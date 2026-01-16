package transformer

import (
	"context"
	"encoding/json"

	"github.com/paladin/iot-protocol-proxy/internal/errors"
	"github.com/paladin/iot-protocol-proxy/internal/model"
)

// JSONPathTransformer JSONPath 转换器
type JSONPathTransformer struct {
	rule TransformRule
}

// NewJSONPathTransformer 创建 JSONPath 转换器
func NewJSONPathTransformer() *JSONPathTransformer {
	return &JSONPathTransformer{}
}

// Transform 执行转换
func (t *JSONPathTransformer) Transform(ctx context.Context, message *model.TransformedMessage) (*model.TransformedMessage, error) {
	// 获取 payload
	payloadMap, ok := message.Payload.(map[string]interface{})
	if !ok {
		// 尝试解析 Data
		if len(message.Data) > 0 {
			if err := json.Unmarshal(message.Data, &payloadMap); err != nil {
				return nil, errors.Wrap(err, errors.ErrTransformFailed, "failed to parse payload as JSON")
			}
			message.Payload = payloadMap
		} else {
			payloadMap = make(map[string]interface{})
			message.Payload = payloadMap
		}
	}

	return message, nil
}

// Validate 验证规则
func (t *JSONPathTransformer) Validate(rule TransformRule) error {
	return nil
}

// EvaluateJSONPath 评估 JSONPath 表达式
func EvaluateJSONPath(payload interface{}, jsonPath string) (interface{}, error) {
	// 简化实现：仅支持基础路径提取
	// 完整实现可以使用 github.com/oliveagle/jsonpath 或类似库

	// 将 payload 转换为 map
	payloadMap, ok := payload.(map[string]interface{})
	if !ok {
		return nil, errors.NewError(errors.ErrInvalidJSONPath, "payload must be a JSON object")
	}

	// 简单的 JSONPath 解析
	if jsonPath == "$" || jsonPath == "" {
		return payloadMap, nil
	}

	// 移除 $ 前缀
	path := jsonPath
	if len(path) > 0 && path[0] == '$' {
		path = path[1:]
	}

	// 解析路径（简化版，仅支持 .field 格式）
	path = parseJSONPath(path)

	current := payloadMap
	keys := splitPath(path)

	for _, key := range keys {
		if key == "" {
			continue
		}
		val, ok := current[key]
		if !ok {
			return nil, nil // 路径不存在
		}

		// 如果是最后一个 key，返回值
		if key == keys[len(keys)-1] {
			return val, nil
		}

		// 继续遍历
		nextMap, ok := val.(map[string]interface{})
		if !ok {
			return nil, errors.NewError(errors.ErrInvalidJSONPath, "path element is not an object")
		}
		current = nextMap
	}

	return current, nil
}

// parseJSONPath 解析 JSONPath
func parseJSONPath(path string) string {
	// 移除空格和特殊字符
	result := ""
	for _, ch := range path {
		if ch >= ' ' && ch <= '~' {
			result += string(ch)
		}
	}
	return result
}

// splitPath 分割路径
func splitPath(path string) []string {
	if path == "" {
		return []string{}
	}

	// 按 . 分割
	var keys []string
	current := ""
	for _, ch := range path {
		if ch == '.' {
			if current != "" {
				keys = append(keys, current)
				current = ""
			}
		} else {
			current += string(ch)
		}
	}
	if current != "" {
		keys = append(keys, current)
	}

	return keys
}

// ExtractField 从 payload 提取字段
func ExtractField(payload interface{}, fieldPath string) (interface{}, error) {
	if fieldPath == "" {
		return payload, nil
	}

	payloadMap, ok := payload.(map[string]interface{})
	if !ok {
		return nil, errors.NewError(errors.ErrTransformFailed, "payload must be a JSON object")
	}

	// 解析字段路径
	keys := splitPath(fieldPath)
	current := payloadMap

	for i, key := range keys {
		val, ok := current[key]
		if !ok {
			return nil, nil // 字段不存在
		}

		// 如果是最后一个 key，返回值
		if i == len(keys)-1 {
			return val, nil
		}

		// 继续遍历
		nextMap, ok := val.(map[string]interface{})
		if !ok {
			return nil, errors.NewError(errors.ErrTransformFailed, "field path element is not an object")
		}
		current = nextMap
	}

	return current, nil
}

// SetField 设置字段值
func SetField(payload map[string]interface{}, fieldPath string, value interface{}) error {
	if fieldPath == "" {
		return errors.NewError(errors.ErrInvalidParam, "field path cannot be empty")
	}

	keys := splitPath(fieldPath)
	if len(keys) == 0 {
		return errors.NewError(errors.ErrInvalidParam, "invalid field path")
	}

	// 遍历到倒数第二层
	current := payload
	for i := 0; i < len(keys)-1; i++ {
		key := keys[i]
		next, ok := current[key]
		if !ok {
			// 创建中间对象
			next = make(map[string]interface{})
			current[key] = next
		}

		nextMap, ok := next.(map[string]interface{})
		if !ok {
			return errors.NewError(errors.ErrTransformFailed, "field path element is not an object")
		}
		current = nextMap
	}

	// 设置最终值
	current[keys[len(keys)-1]] = value
	return nil
}

// CloneMap 深拷贝 map
func CloneMap(m map[string]interface{}) map[string]interface{} {
	if m == nil {
		return nil
	}

	data, err := json.Marshal(m)
	if err != nil {
		return make(map[string]interface{})
	}

	var result map[string]interface{}
	if err := json.Unmarshal(data, &result); err != nil {
		return make(map[string]interface{})
	}

	return result
}

// MergeMaps 合并 map
func MergeMaps(base, override map[string]interface{}) map[string]interface{} {
	result := CloneMap(base)
	if result == nil {
		result = make(map[string]interface{})
	}

	for k, v := range override {
		if baseMap, ok := v.(map[string]interface{}); ok {
			if existingMap, ok := result[k].(map[string]interface{}); ok {
				result[k] = MergeMaps(existingMap, baseMap)
			} else {
				result[k] = CloneMap(baseMap)
			}
		} else {
			result[k] = v
		}
	}

	return result
}
