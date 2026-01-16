package transformer

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/oliveagle/jsonpath"
	"github.com/paladin/iot-protocol-proxy/internal/errors"
	"github.com/paladin/iot-protocol-proxy/internal/model"
)

// MappingTransformer 字段映射转换器
type MappingTransformer struct{}

// NewMappingTransformer 创建映射转换器
func NewMappingTransformer() *MappingTransformer {
	return &MappingTransformer{}
}

// Transform 执行映射转换
func (t *MappingTransformer) Transform(ctx context.Context, message *model.TransformedMessage) (*model.TransformedMessage, error) {
	// 获取 payload 为 map
	payloadMap, ok := message.Payload.(map[string]interface{})
	if !ok {
		// 尝试解析 JSON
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

	// 应用映射规则（如果有配置的话，这里使用默认行为：复制数据）
	newPayload := make(map[string]interface{})
	for key, value := range payloadMap {
		newPayload[key] = value
	}

	message.Payload = newPayload
	return message, nil
}

// Validate 验证映射规则
func (t *MappingTransformer) Validate(rule TransformRule) error {
	config, ok := rule.Config["rules"]
	if !ok {
		return errors.NewError(errors.ErrInvalidParam, "mapping rules are required")
	}

	rules, ok := config.([]interface{})
	if !ok {
		return errors.NewError(errors.ErrInvalidParam, "mapping rules must be an array")
	}

	for _, r := range rules {
		rule, ok := r.(map[string]interface{})
		if !ok {
			return errors.NewError(errors.ErrInvalidParam, "each mapping rule must be an object")
		}

		if _, ok := rule["from"]; !ok {
			return errors.NewError(errors.ErrInvalidParam, "mapping rule 'from' is required")
		}

		if _, ok := rule["to"]; !ok {
			return errors.NewError(errors.ErrInvalidParam, "mapping rule 'to' is required")
		}
	}

	return nil
}

// ApplyMapping 应用映射规则
func ApplyMapping(payload map[string]interface{}, rules []map[string]interface{}) (map[string]interface{}, error) {
	result := make(map[string]interface{})

	// 先复制原始数据
	for k, v := range payload {
		result[k] = v
	}

	// 应用映射规则
	for _, rule := range rules {
		from, ok := rule["from"].(string)
		if !ok {
			continue
		}

		to, ok := rule["to"].(string)
		if !ok {
			continue
		}

		// 支持使用 JSONPath 提取值
		var value interface{}
		if len(from) > 0 && from[0] == '$' {
			// JSONPath 表达式
			val, err := jsonpath.JsonPathLookup(payload, from)
			if err != nil {
				return nil, errors.Wrap(err, errors.ErrInvalidJSONPath,
					fmt.Sprintf("failed to evaluate JSONPath: %s", from))
			}
			value = val
		} else {
			// 简单字段名
			var exists bool
			value, exists = payload[from]
			if !exists {
				continue
			}
		}

		result[to] = value

		// 如果配置了删除源字段，则删除
		if deleteOriginal, ok := rule["deleteOriginal"].(bool); ok && deleteOriginal {
			delete(result, from)
		}
	}

	return result, nil
}

// TypeMapping 类型映射配置
type TypeMapping struct {
	From    string      `json:"from"`
	To      string      `json:"to"`
	Type    string      `json:"type"`  // string, int, float, bool
	Scale   float64     `json:"scale"` // 用于数值缩放
	Default interface{} `json:"default"`
}

// ApplyTypeMapping 应用类型映射
func ApplyTypeMapping(value interface{}, mapping TypeMapping) (interface{}, error) {
	if value == nil {
		if mapping.Default != nil {
			return mapping.Default, nil
		}
		return nil, nil
	}

	switch mapping.Type {
	case "string":
		return fmt.Sprintf("%v", value), nil

	case "int":
		switch v := value.(type) {
		case float64:
			if mapping.Scale != 0 {
				return int(v * mapping.Scale), nil
			}
			return int(v), nil
		case int:
			if mapping.Scale != 0 {
				return int(float64(v) * mapping.Scale), nil
			}
			return v, nil
		case string:
			var i int
			if _, err := fmt.Sscanf(v, "%d", &i); err != nil {
				return nil, errors.Wrap(err, errors.ErrTransformFailed, "failed to convert string to int")
			}
			if mapping.Scale != 0 {
				return int(float64(i) * mapping.Scale), nil
			}
			return i, nil
		default:
			return nil, errors.NewError(errors.ErrTransformFailed,
				fmt.Sprintf("unsupported type conversion to int: %T", value))
		}

	case "float":
		switch v := value.(type) {
		case float64:
			if mapping.Scale != 0 {
				return v * mapping.Scale, nil
			}
			return v, nil
		case int:
			result := float64(v)
			if mapping.Scale != 0 {
				return result * mapping.Scale, nil
			}
			return result, nil
		case string:
			var f float64
			if _, err := fmt.Sscanf(v, "%f", &f); err != nil {
				return nil, errors.Wrap(err, errors.ErrTransformFailed, "failed to convert string to float")
			}
			if mapping.Scale != 0 {
				return f * mapping.Scale, nil
			}
			return f, nil
		default:
			return nil, errors.NewError(errors.ErrTransformFailed,
				fmt.Sprintf("unsupported type conversion to float: %T", value))
		}

	case "bool":
		switch v := value.(type) {
		case bool:
			return v, nil
		case string:
			return v == "true" || v == "1", nil
		case float64:
			return v != 0, nil
		case int:
			return v != 0, nil
		default:
			return nil, errors.NewError(errors.ErrTransformFailed,
				fmt.Sprintf("unsupported type conversion to bool: %T", value))
		}

	default:
		return value, nil
	}
}
