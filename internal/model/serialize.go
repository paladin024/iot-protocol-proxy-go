package model

import (
	"encoding/json"
	"fmt"
)

// SerializePayload 序列化 Payload 为 JSON 字节数组
func SerializePayload(payload interface{}) ([]byte, error) {
	if payload == nil {
		return []byte("{}"), nil
	}

	switch v := payload.(type) {
	case []byte:
		return v, nil
	case string:
		return []byte(v), nil
	case map[string]interface{}:
		return json.Marshal(v)
	default:
		data, err := json.Marshal(v)
		if err != nil {
			return nil, fmt.Errorf("failed to serialize payload: %w", err)
		}
		return data, nil
	}
}

// DeserializePayload 反序列化 JSON 字节数组为 Payload
func DeserializePayload(data []byte, target interface{}) error {
	if len(data) == 0 {
		return nil
	}

	if err := json.Unmarshal(data, target); err != nil {
		return fmt.Errorf("failed to deserialize payload: %w", err)
	}

	return nil
}
