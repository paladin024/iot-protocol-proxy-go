package transformer

import (
	"context"
	"fmt"

	"github.com/paladin/iot-protocol-proxy/internal/errors"
	"github.com/paladin/iot-protocol-proxy/internal/model"
)

// TransformRule 转换规则
type TransformRule struct {
	Type   string                 `json:"type"`
	Config map[string]interface{} `json:"config"`
}

// Transformer 转换器接口
type Transformer interface {
	// Transform 执行转换
	Transform(ctx context.Context, message *model.TransformedMessage) (*model.TransformedMessage, error)

	// Validate 验证转换规则
	Validate(rule TransformRule) error
}

// Engine 转换引擎
type Engine struct {
	transformers map[string]Transformer
}

// NewEngine 创建转换引擎
func NewEngine() *Engine {
	return &Engine{
		transformers: make(map[string]Transformer),
	}
}

// Register 注册转换器
func (e *Engine) Register(transformType string, transformer Transformer) {
	e.transformers[transformType] = transformer
}

// Transform 执行单个转换
func (e *Engine) Transform(ctx context.Context, message *model.TransformedMessage, rule TransformRule) (*model.TransformedMessage, error) {
	transformer, ok := e.transformers[rule.Type]
	if !ok {
		return nil, errors.NewErrorWithDetails(errors.ErrTransformFailed,
			fmt.Sprintf("unsupported transform type: %s", rule.Type),
			"Please register the transformer first")
	}

	// 验证规则
	if err := transformer.Validate(rule); err != nil {
		return nil, errors.Wrap(err, errors.ErrTransformFailed,
			fmt.Sprintf("invalid transform rule: %s", rule.Type))
	}

	// 执行转换
	result, err := transformer.Transform(ctx, message)
	if err != nil {
		message.AddTransform(rule.Type, rule.Config, false, err.Error())
		return nil, err
	}

	message.AddTransform(rule.Type, rule.Config, true, "")
	return result, nil
}

// Chain 转换链
type Chain struct {
	engine *Engine
	rules  []TransformRule
}

// NewChain 创建转换链
func NewChain(rules []TransformRule) *Chain {
	return &Chain{
		engine: NewEngine(),
		rules:  rules,
	}
}

// Apply 应用转换链
func (c *Chain) Apply(ctx context.Context, message *model.TransformedMessage) (*model.TransformedMessage, error) {
	result := message

	for _, rule := range c.rules {
		var err error
		result, err = c.engine.Transform(ctx, result, rule)
		if err != nil {
			return result, err
		}
	}

	return result, nil
}

// AddRule 添加转换规则
func (c *Chain) AddRule(rule TransformRule) {
	c.rules = append(c.rules, rule)
}

// GetRules 获取所有规则
func (c *Chain) GetRules() []TransformRule {
	return c.rules
}

// TransformFunc 转换函数类型
type TransformFunc func(ctx context.Context, message *model.TransformedMessage, config map[string]interface{}) (*model.TransformedMessage, error)

// FuncTransformer 函数转换器（用于快速创建自定义转换器）
type FuncTransformer struct {
	transformFunc TransformFunc
	validateFunc  func(rule TransformRule) error
}

// NewFuncTransformer 创建函数转换器
func NewFuncTransformer(fn TransformFunc) *FuncTransformer {
	return &FuncTransformer{
		transformFunc: fn,
		validateFunc:  func(rule TransformRule) error { return nil },
	}
}

// Transform 执行转换
func (f *FuncTransformer) Transform(ctx context.Context, message *model.TransformedMessage) (*model.TransformedMessage, error) {
	return f.transformFunc(ctx, message, nil)
}

// Validate 验证转换规则
func (f *FuncTransformer) Validate(rule TransformRule) error {
	return f.validateFunc(rule)
}

// WithValidate 设置验证函数
func (f *FuncTransformer) WithValidate(fn func(rule TransformRule) error) *FuncTransformer {
	f.validateFunc = fn
	return f
}
