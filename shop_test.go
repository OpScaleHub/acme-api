package main

import (
	"errors"
	"testing"
)

func TestPrice(t *testing.T) {
	lines := []line{{Price: 1450, Qty: 2}, {Price: 600, Qty: 1}} // 3500
	q, err := price(lines, "")
	if err != nil || q.Subtotal != 3500 || q.Discount != 0 || q.Tax != 315 || q.Total != 3815 {
		t.Fatalf("no code: %+v %v", q, err)
	}
	q, err = price(lines, " welcome10 ")
	// 10 % off 3500 = 350; tax 9 % of 3150 = 283.5 → 284; total 3434.
	if err != nil || q.Code != "WELCOME10" || q.Discount != 350 || q.Tax != 284 || q.Total != 3434 {
		t.Fatalf("WELCOME10: %+v %v", q, err)
	}
	if _, err := price(lines, "FREE"); !errors.Is(err, errBadCode) {
		t.Fatalf("unknown code accepted: %v", err)
	}
}
