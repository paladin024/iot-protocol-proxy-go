package errors

// ErrorCode 错误码类型
type ErrorCode int

const (
	// Success 成功
	Success ErrorCode = 0

	// 通用错误 1000-1999
	ErrUnknown      ErrorCode = 1000
	ErrInvalidParam ErrorCode = 1001
	ErrTimeout      ErrorCode = 1002
	ErrRateLimit    ErrorCode = 1003
	ErrCancelled    ErrorCode = 1004

	// 配置错误 2000-2999
	ErrConfigLoad     ErrorCode = 2000
	ErrConfigValidate ErrorCode = 2001
	ErrConfigMissing  ErrorCode = 2002

	// 连接错误 3000-3999
	ErrConnectFailed   ErrorCode = 3000
	ErrDisconnected    ErrorCode = 3001
	ErrReconnectFailed ErrorCode = 3002

	// 协议错误 4000-4999
	ErrProtocolParse        ErrorCode = 4000
	ErrProtocolEncode       ErrorCode = 4001
	ErrProtocolNotSupported ErrorCode = 4002

	// 加密错误 5000-5999
	ErrEncryptFailed ErrorCode = 5000
	ErrDecryptFailed ErrorCode = 5001
	ErrSignFailed    ErrorCode = 5002
	ErrVerifyFailed  ErrorCode = 5003

	// 插件错误 6000-6999
	ErrPluginLoad ErrorCode = 6000
	ErrPluginInit ErrorCode = 6001
	ErrPluginExec ErrorCode = 6002

	// 路由错误 7000-7999
	ErrRouteNotFound       ErrorCode = 7000
	ErrRouteConflict       ErrorCode = 7001
	ErrRouteTargetNotFound ErrorCode = 7002

	// 转换错误 8000-8999
	ErrTransformFailed ErrorCode = 8000
	ErrInvalidJSONPath ErrorCode = 8001
)

// String 返回错误码的字符串表示
func (e ErrorCode) String() string {
	switch e {
	case Success:
		return "SUCCESS"
	case ErrUnknown:
		return "UNKNOWN_ERROR"
	case ErrInvalidParam:
		return "INVALID_PARAM"
	case ErrTimeout:
		return "TIMEOUT"
	case ErrRateLimit:
		return "RATE_LIMIT"
	case ErrCancelled:
		return "CANCELLED"
	case ErrConfigLoad:
		return "CONFIG_LOAD"
	case ErrConfigValidate:
		return "CONFIG_VALIDATE"
	case ErrConfigMissing:
		return "CONFIG_MISSING"
	case ErrConnectFailed:
		return "CONNECT_FAILED"
	case ErrDisconnected:
		return "DISCONNECTED"
	case ErrReconnectFailed:
		return "RECONNECT_FAILED"
	case ErrProtocolParse:
		return "PROTOCOL_PARSE"
	case ErrProtocolEncode:
		return "PROTOCOL_ENCODE"
	case ErrProtocolNotSupported:
		return "PROTOCOL_NOT_SUPPORTED"
	case ErrEncryptFailed:
		return "ENCRYPT_FAILED"
	case ErrDecryptFailed:
		return "DECRYPT_FAILED"
	case ErrSignFailed:
		return "SIGN_FAILED"
	case ErrVerifyFailed:
		return "VERIFY_FAILED"
	case ErrPluginLoad:
		return "PLUGIN_LOAD"
	case ErrPluginInit:
		return "PLUGIN_INIT"
	case ErrPluginExec:
		return "PLUGIN_EXEC"
	case ErrRouteNotFound:
		return "ROUTE_NOT_FOUND"
	case ErrRouteConflict:
		return "ROUTE_CONFLICT"
	case ErrRouteTargetNotFound:
		return "ROUTE_TARGET_NOT_FOUND"
	case ErrTransformFailed:
		return "TRANSFORM_FAILED"
	case ErrInvalidJSONPath:
		return "INVALID_JSONPATH"
	default:
		return "UNKNOWN"
	}
}

// GetDescription 获取错误描述
func (e ErrorCode) GetDescription() string {
	descriptions := map[ErrorCode]string{
		Success:                 "操作成功",
		ErrUnknown:              "未知错误",
		ErrInvalidParam:         "无效的参数",
		ErrTimeout:              "操作超时",
		ErrRateLimit:            "超过频率限制",
		ErrCancelled:            "操作已取消",
		ErrConfigLoad:           "配置加载失败",
		ErrConfigValidate:       "配置验证失败",
		ErrConfigMissing:        "缺少必要的配置",
		ErrConnectFailed:        "连接失败",
		ErrDisconnected:         "连接已断开",
		ErrReconnectFailed:      "重连失败",
		ErrProtocolParse:        "协议解析失败",
		ErrProtocolEncode:       "协议编码失败",
		ErrProtocolNotSupported: "不支持的协议",
		ErrEncryptFailed:        "加密失败",
		ErrDecryptFailed:        "解密失败",
		ErrSignFailed:           "签名失败",
		ErrVerifyFailed:         "验签失败",
		ErrPluginLoad:           "插件加载失败",
		ErrPluginInit:           "插件初始化失败",
		ErrPluginExec:           "插件执行失败",
		ErrRouteNotFound:        "路由不存在",
		ErrRouteConflict:        "路由冲突",
		ErrRouteTargetNotFound:  "路由目标不存在",
		ErrTransformFailed:      "数据转换失败",
		ErrInvalidJSONPath:      "无效的JSONPath表达式",
	}
	if desc, ok := descriptions[e]; ok {
		return desc
	}
	return "未定义的错误"
}
