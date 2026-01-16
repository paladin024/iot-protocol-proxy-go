package transformer

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/paladin/iot-protocol-proxy/internal/errors"
	"github.com/paladin/iot-protocol-proxy/internal/model"
)

// ConverterTransformer 类型转换器
type ConverterTransformer struct{}

// NewConverterTransformer 创建类型转换器
func NewConverterTransformer() *ConverterTransformer {
	return &ConverterTransformer{}
}

// Transform 执行类型转换
func (t *ConverterTransformer) Transform(ctx context.Context, message *model.TransformedMessage) (*model.TransformedMessage, error) {
	return message, nil
}

// ApplyFieldConversion 应用字段转换
func ApplyFieldConversion(message *model.TransformedMessage, fieldPath, targetType string, scale float64) error {
	payloadMap, ok := message.Payload.(map[string]interface{})
	if !ok {
		return errors.NewError(errors.ErrTransformFailed, "payload must be a JSON object")
	}

	// 提取字段值
	value, err := ExtractField(payloadMap, fieldPath)
	if err != nil {
		return err
	}

	// 转换类型
	converted, err := ConvertValue(value, targetType, scale)
	if err != nil {
		return err
	}

	// 设置转换后的值
	if err := SetField(payloadMap, fieldPath, converted); err != nil {
		return err
	}

	// 更新 payload
	message.Payload = payloadMap
	return nil
}

// Validate 验证转换规则
func (t *ConverterTransformer) Validate(rule TransformRule) error {
	config, ok := rule.Config["field"]
	if !ok {
		return errors.NewError(errors.ErrInvalidParam, "converter requires 'field' config")
	}

	if _, ok := config.(string); !ok {
		return errors.NewError(errors.ErrInvalidParam, "converter 'field' must be a string")
	}

	return nil
}

// ConvertValue 转换值类型
func ConvertValue(value interface{}, targetType string, scale float64) (interface{}, error) {
	if value == nil {
		return nil, nil
	}

	switch targetType {
	case "string", "str":
		return fmt.Sprintf("%v", value), nil

	case "int", "integer":
		return convertToInt(value, scale)

	case "float", "double":
		return convertToFloat(value, scale)

	case "bool", "boolean":
		return convertToBool(value)

	case "json":
		return convertToJSON(value)

	default:
		return value, nil
	}
}

// convertToInt 转换为整数
func convertToInt(value interface{}, scale float64) (int, error) {
	switch v := value.(type) {
	case float64:
		result := int(v)
		if scale != 0 {
			result = int(float64(v) * scale)
		}
		return result, nil

	case int:
		result := v
		if scale != 0 {
			result = int(float64(v) * scale)
		}
		return result, nil

	case int64:
		result := int(v)
		if scale != 0 {
			result = int(float64(v) * scale)
		}
		return result, nil

	case string:
		var f float64
		if _, err := fmt.Sscanf(v, "%f", &f); err != nil {
			return 0, errors.Wrap(err, errors.ErrTransformFailed, "failed to parse string to int")
		}
		result := int(f)
		if scale != 0 {
			result = int(f * scale)
		}
		return result, nil

	case bool:
		if v {
			return 1, nil
		}
		return 0, nil

	default:
		return 0, errors.NewError(errors.ErrTransformFailed,
			fmt.Sprintf("cannot convert %T to int", value))
	}
}

// convertToFloat 转换为浮点数
func convertToFloat(value interface{}, scale float64) (float64, error) {
	switch v := value.(type) {
	case float64:
		if scale != 0 {
			return v * scale, nil
		}
		return v, nil

	case int:
		result := float64(v)
		if scale != 0 {
			return result * scale, nil
		}
		return result, nil

	case int64:
		result := float64(v)
		if scale != 0 {
			return result * scale, nil
		}
		return result, nil

	case string:
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return 0, errors.Wrap(err, errors.ErrTransformFailed, "failed to parse string to float")
		}
		if scale != 0 {
			return f * scale, nil
		}
		return f, nil

	case bool:
		if v {
			return 1.0, nil
		}
		return 0.0, nil

	default:
		return 0, errors.NewError(errors.ErrTransformFailed,
			fmt.Sprintf("cannot convert %T to float", value))
	}
}

// convertToBool 转换为布尔值
func convertToBool(value interface{}) (bool, error) {
	switch v := value.(type) {
	case bool:
		return v, nil

	case string:
		return v == "true" || v == "1" || v == "yes", nil

	case float64:
		return v != 0, nil

	case int:
		return v != 0, nil

	case int64:
		return v != 0, nil

	default:
		return false, errors.NewError(errors.ErrTransformFailed,
			fmt.Sprintf("cannot convert %T to bool", value))
	}
}

// convertToJSON 转换为 JSON
func convertToJSON(value interface{}) (interface{}, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrTransformFailed, "failed to convert to JSON")
	}
	return string(data), nil
}

// ScaleValue 缩放数值
func ScaleValue(value interface{}, scale float64) (interface{}, error) {
	if scale == 0 || scale == 1 {
		return value, nil
	}

	switch v := value.(type) {
	case int:
		return int(float64(v) * scale), nil

	case int64:
		return int64(float64(v) * scale), nil

	case float64:
		return v * scale, nil

	case float32:
		return float32(float64(v) * scale), nil

	default:
		return value, nil
	}
}
