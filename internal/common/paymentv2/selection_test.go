package paymentv2

import "testing"

func TestValidSelectionJSON(t *testing.T) {
	const id = `"6eb87cc1-a5e9-402d-8df0-72175d7dd5c5"`
	for _, body := range []string{
		`{"saved_instrument_id":null}`,
		`{"saved_instrument_id":"00000000-0000-0000-0000-000000000000"}`,
		`{"saved_instrument_id":"6EB87CC1A5E9402D8DF072175D7DD5C5"}`,
		`{"Saved_instrument_id":` + id + `}`,
		`{"saved_instrument_id":` + id + `,"saved_instrument_id":` + id + `}`,
		`{"saved_instrument_id":` + id + `,"instrument_token":""}`,
		`{"saved_instrument_id":` + id + `,"payment_method":null}`,
		`{"saved_instrument_id":` + id + `,"PAYMENT_METHOD":"pm_example"}`,
		`{"saved_instrument_id":` + id + `} {}`,
	} {
		if ValidSelectionJSON([]byte(body)) {
			t.Errorf("accepted invalid selection %q", body)
		}
	}
	for _, body := range []string{`{"items":[],"saved_instrument_id":` + id + `}`, `{"payment_method":"pm_example"}`, `{"method_id":"qr"}`} {
		if !ValidSelectionJSON([]byte(body)) {
			t.Errorf("rejected %q", body)
		}
	}
}
