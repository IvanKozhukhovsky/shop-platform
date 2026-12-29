package notification

import (
	"errors"
	"testing"
	"time"
)

func TestNextAttempt(t *testing.T) {
	transient := errors.New("unavailable")
	for _, test := range []struct {
		retries int
		err     error
		status  DeliveryStatus
		delay   time.Duration
	}{
		{0, nil, DeliveryStatusSent, 0},
		{0, transient, DeliveryStatusFailed, time.Second},
		{3, transient, DeliveryStatusFailed, 8 * time.Second},
		{0, errPermanentWebhook, DeliveryStatusDeadLetter, 0},
		{maxRetries, transient, DeliveryStatusDeadLetter, 0},
		{maxRetries, nil, DeliveryStatusSent, 0},
	} {
		if status, delay := nextAttempt(test.retries, test.err); status != test.status || delay != test.delay {
			t.Fatalf("nextAttempt(%d, %v) = %s, %v", test.retries, test.err, status, delay)
		}
	}
}
