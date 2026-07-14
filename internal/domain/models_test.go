package domain

import "testing"

// TestForOutcome_Yes returns the stored book unchanged (outcome normalized to YES).
func TestForOutcome_Yes(t *testing.T) {
	book := OrderBook{
		MarketTicker: "MKT-1",
		Bids:         []PriceLevel{{Price: "0.40", Size: "100"}, {Price: "0.39", Size: "50"}},
		Asks:         []PriceLevel{{Price: "0.60", Size: "200"}},
	}

	got := book.ForOutcome(OutcomeYes)
	if got.OutcomeName != OutcomeYes {
		t.Fatalf("outcome = %q, want YES", got.OutcomeName)
	}
	if got.BestBid().Price != "0.40" || got.BestAsk().Price != "0.60" {
		t.Errorf("YES best bid/ask = %s/%s, want 0.40/0.60", got.BestBid().Price, got.BestAsk().Price)
	}
}

// TestForOutcome_No complements prices (1 - p) and swaps the two sides.
func TestForOutcome_No(t *testing.T) {
	book := OrderBook{
		MarketTicker: "MKT-1",
		Bids:         []PriceLevel{{Price: "0.40", Size: "100"}, {Price: "0.39", Size: "50"}}, // YES bids
		Asks:         []PriceLevel{{Price: "0.60", Size: "200"}},                              // YES asks
	}

	got := book.ForOutcome(OutcomeNo)
	if got.OutcomeName != OutcomeNo {
		t.Fatalf("outcome = %q, want NO", got.OutcomeName)
	}

	// YES ask at 0.60 -> NO bid at 0.40. Single ask means single NO bid.
	if len(got.Bids) != 1 || got.Bids[0].Price != "0.4" || got.Bids[0].Size != "200" {
		t.Errorf("NO bids = %+v, want one level 0.4/200", got.Bids)
	}
	// YES bids at 0.40 and 0.39 -> NO asks at 0.60 and 0.61, sorted ascending.
	if len(got.Asks) != 2 || got.Asks[0].Price != "0.6" || got.Asks[1].Price != "0.61" {
		t.Errorf("NO asks = %+v, want 0.6 then 0.61", got.Asks)
	}
	if got.Asks[0].Size != "100" || got.Asks[1].Size != "50" {
		t.Errorf("NO ask sizes = %s/%s, want 100/50", got.Asks[0].Size, got.Asks[1].Size)
	}
}

// TestComplementPrice_SubCent verifies sub-cent precision is preserved.
func TestComplementPrice_SubCent(t *testing.T) {
	cases := map[Decimal]Decimal{
		"0.342": "0.658",
		"0.34":  "0.66",
		"0.001": "0.999",
		"0.5":   "0.5",
	}
	for in, want := range cases {
		if got := ComplementPrice(in); got != want {
			t.Errorf("ComplementPrice(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestNormalizePrice canonicalizes equal prices written in different forms.
func TestNormalizePrice(t *testing.T) {
	cases := map[string]Decimal{
		"0.34":  "0.34",
		"0.340": "0.34",
		"0.342": "0.342",
		".5":    "0.5",
	}
	for in, want := range cases {
		got, ok := NormalizePrice(in)
		if !ok || got != want {
			t.Errorf("NormalizePrice(%q) = %q (ok=%v), want %q", in, got, ok, want)
		}
	}
}
