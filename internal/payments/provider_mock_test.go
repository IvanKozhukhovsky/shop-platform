package payments

import (
	"testing"
)

func TestNewMockProviderFromConfig_Defaults(t *testing.T) {
	p, err := NewMockProviderFromConfig("")
	if err != nil {
		t.Fatal(err)
	}
	if p.AuthorizeSuccessRate != 0.85 || p.CaptureSuccessRate != 0.95 || p.RefundSuccessRate != 0.98 {
		t.Fatalf("defaults: %+v", p)
	}
}

func TestNewMockProviderFromConfig_JSON(t *testing.T) {
	p, err := NewMockProviderFromConfig(`{"authorize_success_rate":1,"capture_success_rate":1,"refund_success_rate":1}`)
	if err != nil {
		t.Fatal(err)
	}
	if p.AuthorizeSuccessRate != 1 || p.CaptureSuccessRate != 1 || p.RefundSuccessRate != 1 {
		t.Fatalf("overrides: %+v", p)
	}
}
