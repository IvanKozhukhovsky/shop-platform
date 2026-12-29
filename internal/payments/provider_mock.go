package payments

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"math/big"
	"time"
)

// MockProvider emulates PSP behavior with probabilistic outcomes (dev / load tests).
type MockProvider struct {
	AuthorizeSuccessRate float64
	CaptureSuccessRate   float64
	RefundSuccessRate    float64
}

func NewMockProvider() *MockProvider {
	return &MockProvider{
		AuthorizeSuccessRate: 0.85,
		CaptureSuccessRate:   0.95,
		RefundSuccessRate:    0.98,
	}
}

func (m *MockProvider) Name() ProviderName { return ProviderMock }

func (*MockProvider) ValidateInstrument(method, mode, token string) bool {
	return method == "qr" && mode == "automatic" && token == "" ||
		method == "card" && mode == "manual" && (token == "" || validCardToken(token))
}

func (m *MockProvider) Authorize(_ context.Context, in *ProviderAuthorizeInput) (*ProviderResult, error) {
	if in.MethodID != "" || in.CaptureMode != "" {
		if !m.ValidateInstrument(in.MethodID, in.CaptureMode, in.PaymentMethod) {
			return nil, errInvalidRequest
		}
		if in.CaptureMode == "automatic" {
			return &ProviderResult{ProviderPaymentID: "mock:" + in.InternalPaymentID.String(), Status: PaymentStatusCaptured}, nil
		}
	}
	if !shouldSucceed(m.AuthorizeSuccessRate) {
		return nil, ErrPaymentAuthorizationFailed
	}
	ref := "mock:" + in.InternalPaymentID.String()
	return &ProviderResult{ProviderPaymentID: ref, Status: PaymentStatusAuthorized}, nil
}

func (m *MockProvider) Capture(_ context.Context, in *ProviderCaptureInput) (*ProviderResult, error) {
	if in.CaptureMode != "" && in.CaptureMode != "manual" {
		return nil, errInvalidRequest
	}
	if !shouldSucceed(m.CaptureSuccessRate) {
		return nil, ErrPaymentCaptureFailed
	}
	return &ProviderResult{Status: PaymentStatusCaptured}, nil
}

func (m *MockProvider) Refund(_ context.Context, _ *ProviderRefundInput) (*ProviderResult, error) {
	if !shouldSucceed(m.RefundSuccessRate) {
		return nil, ErrPaymentRefundFailed
	}
	return &ProviderResult{Status: PaymentStatusRefunded}, nil
}

func (m *MockProvider) Void(_ context.Context, _ *ProviderVoidInput) (*ProviderResult, error) {
	return &ProviderResult{Status: PaymentStatusVoided}, nil
}

func shouldSucceed(probability float64) bool {
	n, err := rand.Int(rand.Reader, big.NewInt(100))
	if err != nil {
		return time.Now().UnixNano()%100 < int64(probability*100)
	}
	return n.Int64() < int64(probability*100)
}

// MockProviderConfig JSON for PAYMENT_MOCK_CONFIG (optional fields override defaults).
type mockProviderConfigJSON struct {
	AuthorizeSuccessRate *float64 `json:"authorize_success_rate"`
	CaptureSuccessRate   *float64 `json:"capture_success_rate"`
	RefundSuccessRate    *float64 `json:"refund_success_rate"`
}

// NewMockProviderFromConfig parses optional JSON; empty string yields defaults.
func NewMockProviderFromConfig(raw string) (*MockProvider, error) {
	p := NewMockProvider()
	if raw == "" {
		return p, nil
	}
	var cfg mockProviderConfigJSON
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		return nil, fmt.Errorf("parse PAYMENT_MOCK_CONFIG: %w", err)
	}
	if cfg.AuthorizeSuccessRate != nil {
		p.AuthorizeSuccessRate = *cfg.AuthorizeSuccessRate
	}
	if cfg.CaptureSuccessRate != nil {
		p.CaptureSuccessRate = *cfg.CaptureSuccessRate
	}
	if cfg.RefundSuccessRate != nil {
		p.RefundSuccessRate = *cfg.RefundSuccessRate
	}
	return p, nil
}

var _ PaymentProvider = (*MockProvider)(nil)
