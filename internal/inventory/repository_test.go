package inventory

import (
	"errors"
	"math"
	"slices"
	"testing"

	"github.com/google/uuid"
)

func TestNormalizeItems(t *testing.T) {
	a, b := uuid.UUID{1}, uuid.UUID{2}
	items := []ReservationItemRequest{{b, 1}, {a, 4}, {b, 2}}
	got, err := normalizeItems(items)
	if err != nil || !slices.Equal(got, []ReservationItemRequest{{a, 4}, {b, 3}}) {
		t.Fatalf("normalized %v, err %v", got, err)
	}
	for _, invalid := range [][]ReservationItemRequest{
		nil, {{a, -1}}, {{uuid.Nil, 3}}, {{a, 0}}, {{b, math.MaxInt32}, {b, 1}},
	} {
		if _, err := normalizeItems(invalid); !errors.Is(err, ErrInvalidQuantity) {
			t.Fatalf("accepted invalid input %v", invalid)
		}
	}
}
