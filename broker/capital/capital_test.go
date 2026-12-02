package capital

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/unitz007/aegis/broker"
)

// newTestAdapter wires the adapter against a custom base URL and pre-populates
// the session tokens so ensureSession() skips the auth call in tests.
func newTestAdapter(baseURL string) *Adapter {
	a := &Adapter{
		baseURL:         baseURL,
		apiKey:          "test-key",
		email:           "test@example.com",
		password:        "test-password",
		client:          &http.Client{Timeout: 5 * time.Second},
		orderSources:    make(map[string]string),
		orderTradeTypes: make(map[string]string),
	}
	a.cst = "test-cst"
	a.secToken = "test-sec"
	a.sessionExp = time.Now().Add(time.Hour)
	// gate is nil — tests skip rate-pacing for speed
	return a
}

// ── capitalClampStop unit tests ───────────────────────────────────────────────

// TestCapitalClampStop_DirectionAware_SideGuard is the safety-critical regression
// suite for the direction-aware stop clamp. Ported verbatim from finOS
// capital_adapter_test.go TestCapitalClampStop_DirectionAware_SideGuard.
func TestCapitalClampStop_DirectionAware_SideGuard(t *testing.T) {
	cases := []struct {
		name      string
		errStr    string
		wantLevel float64
		wantOK    bool
	}{
		{
			name:      "BUY: stoploss.maxvalue clamps to broker boundary",
			errStr:    `capital POST /api/v1/positions → HTTP 400: {"errorCode":"error.invalid.stoploss.maxvalue: 1.07100"}`,
			wantLevel: 1.07100,
			wantOK:    true,
		},
		{
			name:      "SELL: stoploss.minvalue clamps to broker boundary",
			errStr:    `capital POST /api/v1/workingorders → HTTP 400: {"errorCode":"error.invalid.stoploss.minvalue: 1.09250"}`,
			wantLevel: 1.09250,
			wantOK:    true,
		},
		{
			// Wrong-side regression: a SELL order receiving a maxvalue error (which is the
			// BUY-side error) must NOT silently clamp — the function returns the numeric level
			// from whichever key it finds first, so the caller must only apply the clamp when
			// the level is on the correct side of entry. This test verifies that capitalClampStop
			// parses stoploss.maxvalue correctly even in a SELL error (the caller's guard
			// `pl.StopLevel != nil` is the safety invariant that prevents the wrong-side apply).
			name:      "stoploss.maxvalue parse succeeds regardless of direction context",
			errStr:    `capital POST /api/v1/workingorders → HTTP 400: {"errorCode":"error.invalid.stoploss.maxvalue: 0.795905"}`,
			wantLevel: 0.795905,
			wantOK:    true,
		},
		{
			name:   "non-stop error returns ok=false — no clamp triggered",
			errStr: `capital POST /api/v1/positions → HTTP 400: {"errorCode":"error.invalid.size.minvalue: 1000"}`,
			wantOK: false,
		},
		{
			name:   "unrelated error returns ok=false",
			errStr: `capital http: context deadline exceeded`,
			wantOK: false,
		},
		{
			name:   "empty error string returns ok=false",
			errStr: ``,
			wantOK: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lvl, ok := capitalClampStop(tc.errStr)
			if ok != tc.wantOK {
				t.Fatalf("capitalClampStop ok=%v, want %v (errStr=%q)", ok, tc.wantOK, tc.errStr)
			}
			if ok && lvl != tc.wantLevel {
				t.Errorf("capitalClampStop level=%v, want %v", lvl, tc.wantLevel)
			}
		})
	}
}

// ── placeLimitOrder stop-clamp integration tests ──────────────────────────────

// TestCapitalAdapter_PlaceLimitOrder_StopClamp_BUY_maxvalue verifies that when Capital
// rejects a BUY limit order with stoploss.maxvalue (stop too close), the adapter
// clamps the stop to the returned level and retries — matching the USD/CHF production
// error "error.invalid.stoploss.maxvalue: 0.795905".
func TestCapitalAdapter_PlaceLimitOrder_StopClamp_BUY_maxvalue(t *testing.T) {
	const (
		clampLevel    = 0.795905
		dealReference = "DEAL_USDCHF_001"
		dealID        = "DI_USDCHF_001"
	)

	var callCount atomic.Int32
	var retryStopLevel float64

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v1/workingorders" && r.Method == http.MethodPost:
			n := callCount.Add(1)
			if n == 1 {
				// First call: reject with maxvalue stop-distance error.
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"errorCode":"error.invalid.stoploss.maxvalue: 0.795905"}`))
				return
			}
			// Second call: capture the retried stop level and succeed.
			var body struct {
				StopLevel *float64 `json:"stopLevel"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("failed to decode retry body: %v", err)
			}
			if body.StopLevel != nil {
				retryStopLevel = *body.StopLevel
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"dealReference":"` + dealReference + `","status":"SUCCESS"}`))

		case strings.HasPrefix(r.URL.Path, "/api/v1/confirms/") && r.Method == http.MethodGet:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"ACCEPTED","dealId":"` + dealID + `","level":0.7982,"stopLevel":` +
				`0.795905,"profitLevel":0.810,"date":"2026-06-11T10:00:00.000"}`))

		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	a := newTestAdapter(srv.URL)

	// BUY limit: entry 0.7982, stop 0.7977 (too tight — Capital requires ≤ 0.795905).
	req := broker.TradeRequest{
		Symbol:     "USD/CHF",
		Units:      1000,
		EntryPrice: 0.7982,
		StopLoss:   0.7977,
		TakeProfit: 0.810,
	}

	receipt, err := a.placeLimitOrder(context.Background(), req)
	if err != nil {
		t.Fatalf("placeLimitOrder returned error after stop clamp: %v", err)
	}

	// The order must have been retried (two POST calls total).
	if got := callCount.Load(); got != 2 {
		t.Errorf("workingorders POST called %d times, want 2 (initial + clamp retry)", got)
	}

	// The retried request must carry the broker-specified clamped level.
	if retryStopLevel != clampLevel {
		t.Errorf("retry stopLevel = %v, want %v (the clamped level from maxvalue error)", retryStopLevel, clampLevel)
	}

	// Receipt must carry a deal ID and correct broker stamp.
	if receipt.BrokerTradeID == "" {
		t.Errorf("receipt.BrokerTradeID is empty, want a deal ID")
	}
	if receipt.Broker != "capital" {
		t.Errorf("receipt.Broker = %q, want capital", receipt.Broker)
	}
}

// TestCapitalAdapter_PlaceLimitOrder_StopClamp_SELL_minvalue verifies the symmetric
// SELL path: stoploss.minvalue is caught and the stop is clamped to the returned level.
func TestCapitalAdapter_PlaceLimitOrder_StopClamp_SELL_minvalue(t *testing.T) {
	const (
		clampLevel    = 1.09250
		dealReference = "DEAL_EURUSD_SELL_001"
		dealID        = "DI_EURUSD_SELL_001"
	)

	var callCount atomic.Int32
	var retryStopLevel float64

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v1/workingorders" && r.Method == http.MethodPost:
			n := callCount.Add(1)
			if n == 1 {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"errorCode":"error.invalid.stoploss.minvalue: 1.09250"}`))
				return
			}
			var body struct {
				StopLevel *float64 `json:"stopLevel"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("failed to decode retry body: %v", err)
			}
			if body.StopLevel != nil {
				retryStopLevel = *body.StopLevel
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"dealReference":"` + dealReference + `","status":"SUCCESS"}`))

		case strings.HasPrefix(r.URL.Path, "/api/v1/confirms/") && r.Method == http.MethodGet:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"ACCEPTED","dealId":"` + dealID + `","level":1.0900,"stopLevel":` +
				`1.09250,"profitLevel":1.075,"date":"2026-06-11T10:00:00.000"}`))

		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	a := newTestAdapter(srv.URL)

	// SELL limit: entry 1.0900, stop 1.0920 (too tight — Capital requires ≥ 1.09250).
	req := broker.TradeRequest{
		Symbol:     "EUR/USD",
		Units:      -1000,
		EntryPrice: 1.0900,
		StopLoss:   1.0920,
		TakeProfit: 1.075,
	}

	receipt, err := a.placeLimitOrder(context.Background(), req)
	if err != nil {
		t.Fatalf("placeLimitOrder returned error after stop clamp (SELL): %v", err)
	}

	if got := callCount.Load(); got != 2 {
		t.Errorf("workingorders POST called %d times, want 2", got)
	}
	if retryStopLevel != clampLevel {
		t.Errorf("retry stopLevel = %v, want %v", retryStopLevel, clampLevel)
	}
	if receipt.BrokerTradeID == "" {
		t.Errorf("receipt.BrokerTradeID is empty")
	}
}

// TestCapitalAdapter_PlaceMarketOrder_StopClamp_BUY_maxvalue verifies that the market
// order path also self-heals a stoploss.maxvalue rejection by clamping and retrying.
func TestCapitalAdapter_PlaceMarketOrder_StopClamp_BUY_maxvalue(t *testing.T) {
	const (
		clampLevel    = 1.07100
		dealReference = "DEAL_EURUSD_MKT_001"
		dealID        = "DI_EURUSD_MKT_001"
	)

	var callCount atomic.Int32
	var retryStopLevel float64

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v1/positions" && r.Method == http.MethodPost:
			n := callCount.Add(1)
			if n == 1 {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"errorCode":"error.invalid.stoploss.maxvalue: 1.07100"}`))
				return
			}
			var body struct {
				StopLevel *float64 `json:"stopLevel"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("failed to decode retry body: %v", err)
			}
			if body.StopLevel != nil {
				retryStopLevel = *body.StopLevel
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"dealReference":"` + dealReference + `","status":"SUCCESS"}`))

		case strings.HasPrefix(r.URL.Path, "/api/v1/confirms/") && r.Method == http.MethodGet:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"ACCEPTED","dealId":"` + dealID + `","level":1.0800,"stopLevel":` +
				`1.07100,"profitLevel":1.095,"date":"2026-06-11T10:00:00.000"}`))

		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	a := newTestAdapter(srv.URL)

	req := broker.TradeRequest{
		Symbol:     "EUR/USD",
		Units:      1000,
		StopLoss:   1.0790, // too tight
		TakeProfit: 1.095,
	}

	receipt, err := a.placeMarketOrder(context.Background(), req)
	if err != nil {
		t.Fatalf("placeMarketOrder returned error after stop clamp: %v", err)
	}

	if got := callCount.Load(); got != 2 {
		t.Errorf("positions POST called %d times, want 2 (initial + clamp retry)", got)
	}
	if retryStopLevel != clampLevel {
		t.Errorf("retry stopLevel = %v, want %v", retryStopLevel, clampLevel)
	}
	if receipt.BrokerTradeID == "" {
		t.Errorf("receipt.BrokerTradeID is empty")
	}
}

// TestCapitalAdapter_PlaceMarketOrder_REJECTED verifies that a REJECTED status in
// the confirm response surfaces as an error (not a silent empty receipt).
func TestCapitalAdapter_PlaceMarketOrder_REJECTED(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v1/positions" && r.Method == http.MethodPost:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"dealReference":"DEAL_REJECT_001","status":"SUCCESS"}`))
		case strings.HasPrefix(r.URL.Path, "/api/v1/confirms/"):
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"REJECTED","reason":"MARKET_CLOSED"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	a := newTestAdapter(srv.URL)
	req := broker.TradeRequest{Symbol: "EUR/USD", Units: 1000, StopLoss: 1.07, TakeProfit: 1.09}
	_, err := a.placeMarketOrder(context.Background(), req)
	if err == nil {
		t.Fatal("expected error for REJECTED confirm, got nil")
	}
	if !strings.Contains(err.Error(), "MARKET_CLOSED") {
		t.Errorf("error should contain MARKET_CLOSED, got: %v", err)
	}
}

// TestCapitalAdapter_PlaceLimitOrder_REJECTED verifies that a REJECTED working order
// surfaces as an error.
func TestCapitalAdapter_PlaceLimitOrder_REJECTED(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/workingorders" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"dealReference":"REF001","status":"REJECTED","reason":"INSUFFICIENT_FUNDS"}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	a := newTestAdapter(srv.URL)
	req := broker.TradeRequest{
		Symbol: "EUR/USD", Units: 1000,
		EntryPrice: 1.0850, StopLoss: 1.0810, TakeProfit: 1.0910,
	}
	_, err := a.placeLimitOrder(context.Background(), req)
	if err == nil {
		t.Fatal("expected error for REJECTED limit order, got nil")
	}
	if !strings.Contains(err.Error(), "INSUFFICIENT_FUNDS") {
		t.Errorf("error should contain INSUFFICIENT_FUNDS, got: %v", err)
	}
}

// ── capitalDealSize / unitsToCapitalSize edge cases ───────────────────────────

// TestCapitalDealSize verifies the deal-size selection: crypto Quantity is used
// verbatim (fractional) and the integer Units path is used as given, never raised
// (a size below the minimum is refused before sending: see TestPlaceTrade_BelowTheMinimumIsRefusedNeverRaised).
// Regression for the crypto over-max bug.
func TestCapitalDealSize(t *testing.T) {
	cases := []struct {
		name string
		req  broker.TradeRequest
		want float64
	}{
		{"crypto fractional preserved", broker.TradeRequest{Symbol: "BTCUSD", Quantity: 0.00126}, 0.00126},
		{"crypto short uses abs", broker.TradeRequest{Symbol: "BTCUSD", Units: -1, Quantity: -0.05}, 0.05},
		{"crypto small not floored to 1000", broker.TradeRequest{Symbol: "ETHUSD", Quantity: 0.001}, 0.001},
		{"forex below the minimum is not raised", broker.TradeRequest{Symbol: "EUR/USD", Units: 200}, 200},
		{"forex above floor unchanged", broker.TradeRequest{Symbol: "EUR/USD", Units: 20000}, 20000},
		{"zero quantity falls through to units", broker.TradeRequest{Symbol: "EUR/USD", Units: 5000, Quantity: 0}, 5000},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := capitalDealSize(tc.req); got != tc.want {
				t.Errorf("capitalDealSize=%v want %v", got, tc.want)
			}
		})
	}
}

// TestUnitsToCapitalSize verifies a size is used exactly as given (only its sign dropped): never raised to a minimum.
func TestUnitsToCapitalSize(t *testing.T) {
	cases := []struct {
		units int
		want  float64
	}{
		{0, 0},
		{500, 500},
		{999, 999},
		{1000, 1000},
		{2500, 2500},
		{-3000, 3000}, // negative units → abs
	}
	for _, tc := range cases {
		got := unitsToCapitalSize(tc.units)
		if got != tc.want {
			t.Errorf("unitsToCapitalSize(%d)=%v want %v", tc.units, got, tc.want)
		}
	}
}

// ── OpenTrades JPY-quote P&L via quoteToUSD ───────────────────────────────────

// TestOpenTrades_JPYQuotePnLConversion verifies that a JPY-quoted position's
// unrealized P&L is converted to USD using the static fallback table when no
// live quote is available (the lookup returns false). This prevents the ~150×
// over-reporting bug where NZD/JPY losses showed as $32 instead of $0.21.
func TestOpenTrades_JPYQuotePnLConversion(t *testing.T) {
	// GBPJPY short: open at 195.00, current offer at 196.00 → loss
	// P&L in JPY = (195.00 - 196.00) × 1000 = -1000 JPY
	// USD conversion factor (static): 1/150 ≈ 0.00667
	// Expected USD P&L ≈ -6.67
	respBody := `{
		"positions": [
			{
				"position": {
					"dealId": "DI_GBPJPY_001",
					"direction": "SELL",
					"size": 1000,
					"level": 195.00,
					"stopLevel": 197.00,
					"profitLevel": 192.00
				},
				"market": {
					"epic": "GBPJPY",
					"bid": 195.50,
					"offer": 196.00
				}
			}
		]
	}`

	// Serve an empty working-orders response so ensureSession is not needed.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/positions":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(respBody))
		default:
			// markets/ calls from the live-lookup fallback inside quoteToUSD
			// return empty so the static table is used instead.
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	a := newTestAdapter(srv.URL)
	trades, err := a.OpenTrades(context.Background())
	if err != nil {
		t.Fatalf("OpenTrades error: %v", err)
	}
	if len(trades) != 1 {
		t.Fatalf("expected 1 trade, got %d", len(trades))
	}

	tr := trades[0]
	if tr.Symbol != "GBP/JPY" {
		t.Errorf("Symbol=%q want GBP/JPY", tr.Symbol)
	}
	if tr.Units != -1000 {
		t.Errorf("Units=%d want -1000 (SELL)", tr.Units)
	}

	// P&L should be in USD (not raw JPY). Raw JPY P&L would be ≈ -1000.
	// After static table conversion (factor ≈ 1/150): ≈ -6.67
	// Verify it is NOT in the raw JPY range (would be ≈ -1000).
	if tr.UnrealizedPnL < -100 || tr.UnrealizedPnL > 0 {
		t.Errorf("UnrealizedPnL=%.4f — expected a small negative USD value (not raw JPY)", tr.UnrealizedPnL)
	}
}

// ── Compile-time interface assertions (also tested at build time) ─────────────

func TestCompileTimeAssertions(t *testing.T) {
	// These will fail to compile if Adapter does not implement the interfaces.
	var _ broker.Port = (*Adapter)(nil)
	var _ broker.DealingRulesProvider = (*Adapter)(nil)
}

// A forex order below Capital.com's smallest trade is refused before anything is sent, with the reason, for market and
// limit orders alike: it is never raised to the minimum (that placed a bigger trade than was asked for). At the minimum
// and above, the size goes as given; crypto quantities are not held to the forex minimum.
func TestPlaceTrade_BelowTheMinimumIsRefusedNeverRaised(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	a := newTestAdapter(srv.URL)
	for _, req := range []broker.TradeRequest{
		{Symbol: "EUR/USD", Units: 200, OrderType: "market", EntryPrice: 1.1, StopLoss: 1.09, TakeProfit: 1.12},
		{Symbol: "EUR/USD", Units: -999, OrderType: "limit", EntryPrice: 1.1, StopLoss: 1.11, TakeProfit: 1.08},
	} {
		_, err := a.PlaceTrade(context.Background(), req)
		if err == nil || !strings.Contains(err.Error(), "below the broker's smallest trade of 1000 units") || !strings.Contains(err.Error(), "nothing was placed") {
			t.Errorf("%d units: refused with the reason, got %v", req.Units, err)
		}
	}
	if _, err := a.PlaceTrade(context.Background(), broker.TradeRequest{Symbol: "EUR/USD", OrderType: "market"}); err == nil || !strings.Contains(err.Error(), "no size") {
		t.Errorf("no size: refused, got %v", err)
	}
	if n := calls.Load(); n != 0 {
		t.Fatalf("nothing may reach the broker for a refused size: %d request(s)", n)
	}
	if err := checkForexSize(broker.TradeRequest{Symbol: "EUR/USD", Units: 1000}); err != nil {
		t.Errorf("the minimum itself is allowed: %v", err)
	}
	if err := checkForexSize(broker.TradeRequest{Symbol: "BTCUSD", Quantity: 0.001}); err != nil {
		t.Errorf("crypto is not held to the forex minimum: %v", err)
	}
}

// Capital.com says whether a deal was accepted in dealStatus; status is the position's or order's state. A working
// order it refused (dealStatus REJECTED, with a dealId) was reported as placed until 2026-10-27, when two approved
// orders never reached the person's account.
func TestCapitalAdapter_ConfirmReadsDealStatus(t *testing.T) {
	for _, c := range []struct {
		name, confirm string
		limit         bool
		wantErr       string
		wantID        string
	}{
		{"a working order refused", `{"date":"2026-10-27T13:17:44","status":"DELETED","dealStatus":"REJECTED","reason":"RISK_CHECK","dealReference":"o_1","dealId":"00000000-6e90-4101-0472-7c8d0015549e"}`, true, "RISK_CHECK", ""},
		{"a market order refused", `{"status":"CLOSED","dealStatus":"REJECTED","reason":"MARKET_CLOSED","dealId":"D2"}`, false, "MARKET_CLOSED", ""},
		{"refused with no reason", `{"dealStatus":"REJECTED"}`, true, "no reason given", ""},
		{"the reason elsewhere", `{"dealStatus":"REJECTED","reason":"SUCCESS","rejectReason":"ORDER_LEVEL_INVALID"}`, true, "ORDER_LEVEL_INVALID", ""},
		{"only how the deal ended", `{"dealStatus":"REJECTED","affectedDeals":[{"dealId":"D9","status":"DELETED"}]}`, true, "deal deleted", ""},
		{"a working order accepted", `{"status":"OPEN","dealStatus":"ACCEPTED","dealId":"D3","level":1.0850}`, true, "", "limit:D3"},
		{"a market order accepted", `{"status":"OPEN","dealStatus":"ACCEPTED","dealId":"D4","level":1.0851}`, false, "", "D4"},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.Method == http.MethodPost && (r.URL.Path == "/api/v1/workingorders" || r.URL.Path == "/api/v1/positions"):
				_, _ = w.Write([]byte(`{"dealReference":"o_1"}`))
			case strings.HasPrefix(r.URL.Path, "/api/v1/confirms/"):
				_, _ = w.Write([]byte(c.confirm))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		a := newTestAdapter(srv.URL)
		req := broker.TradeRequest{Symbol: "EUR/USD", Units: 1000, EntryPrice: 1.0850, StopLoss: 1.0810, TakeProfit: 1.0910}
		var got broker.TradeReceipt
		var err error
		if c.limit {
			got, err = a.placeLimitOrder(context.Background(), req)
		} else {
			got, err = a.placeMarketOrder(context.Background(), req)
		}
		srv.Close()
		switch {
		case c.wantErr != "" && (err == nil || !strings.Contains(err.Error(), c.wantErr)):
			t.Errorf("%s: want a refusal saying %q, got %v (%+v)", c.name, c.wantErr, err, got)
		case c.wantErr == "" && (err != nil || got.BrokerTradeID != c.wantID):
			t.Errorf("%s: want %q, got %q, %v", c.name, c.wantID, got.BrokerTradeID, err)
		}
	}
}

// Capital.com's market details give the share of a position's value held as margin (instrument.marginFactor, a
// percentage); a cancel is confirmed like a deal, and a refused one is an error.
func TestCapitalAdapter_MarginRateAndConfirmedCancel(t *testing.T) {
	cancelVerdict := `{"status":"DELETED","dealStatus":"ACCEPTED","dealId":"W1"}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasPrefix(r.URL.Path, "/api/v1/markets/"):
			_, _ = w.Write([]byte(`{"instrument":{"epic":"USDCAD","marginFactor":3.33,"marginFactorUnit":"PERCENTAGE"},"dealingRules":{"minDealSize":{"unit":"POINTS","value":1000},"maxDealSize":{"unit":"POINTS","value":5000000}}}`))
		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/workingorders/W1":
			_, _ = w.Write([]byte(`{"dealReference":"o_c1"}`))
		case strings.HasPrefix(r.URL.Path, "/api/v1/confirms/"):
			_, _ = w.Write([]byte(cancelVerdict))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	a := newTestAdapter(srv.URL)
	rules, err := a.MarketDealingRules(context.Background(), "USDCAD")
	if err != nil || rules.MarginPercent != 3.33 || rules.MinDealSize != 1000 {
		t.Errorf("rules: %+v %v", rules, err)
	}
	if err := a.CancelOrder(context.Background(), "W1"); err != nil {
		t.Errorf("an accepted cancel: %v", err)
	}
	cancelVerdict = `{"dealStatus":"REJECTED","rejectReason":"ORDER_NOT_FOUND"}`
	if err := a.CancelOrder(context.Background(), "W1"); err == nil || !strings.Contains(err.Error(), "ORDER_NOT_FOUND") {
		t.Errorf("a refused cancel says why: %v", err)
	}
}

// Closing and changing a position or an order is confirmed like a deal: a refusal is an error with Capital.com's
// reason, never a quiet success.
func TestCapitalAdapter_ConfirmedCloseAndAmend(t *testing.T) {
	verdict := `{"dealStatus":"ACCEPTED","status":"CLOSED"}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/positions/P1",
			r.Method == http.MethodPut && r.URL.Path == "/api/v1/positions/P1",
			r.Method == http.MethodPut && r.URL.Path == "/api/v1/workingorders/W1":
			_, _ = w.Write([]byte(`{"dealReference":"o_x1"}`))
		case strings.HasPrefix(r.URL.Path, "/api/v1/confirms/"):
			_, _ = w.Write([]byte(verdict))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	a := newTestAdapter(srv.URL)
	ctx := context.Background()
	if err := a.CloseTrade(ctx, "P1"); err != nil {
		t.Errorf("an accepted close: %v", err)
	}
	if err := a.AmendTrade(ctx, "P1", 1.09, 1.14); err != nil {
		t.Errorf("an accepted amend: %v", err)
	}
	if err := a.AmendOrder(ctx, "W1", 0.836, 0.8368, 0.83477); err != nil {
		t.Errorf("an accepted order amend: %v", err)
	}
	verdict = `{"dealStatus":"REJECTED","reason":"ATTACHED_ORDER_LEVEL_ERROR"}`
	for name, err := range map[string]error{
		"close":       a.CloseTrade(ctx, "P1"),
		"amend":       a.AmendTrade(ctx, "P1", 1.09, 1.14),
		"amend order": a.AmendOrder(ctx, "W1", 0.836, 0.8368, 0.83477),
	} {
		if err == nil || !strings.Contains(err.Error(), "ATTACHED_ORDER_LEVEL_ERROR") {
			t.Errorf("a refused %s says why: %v", name, err)
		}
	}
}

// A position's P&L is Capital.com's own (upl, in the account's currency, so left unsaid) and its open time is read; without upl it
// is worked out as before, in USD, and said to be.
func TestOpenTrades_CapitalsOwnProfitAndOpenTime(t *testing.T) {
	body := `{"positions":[
		{"position":{"dealId":"P1","direction":"SELL","size":20000,"level":0.83623,"stopLevel":0.8368,"profitLevel":0.83477,"upl":-12.34,"currency":"EUR","createdDateUTC":"2026-11-02T09:06:10.123"},
		 "market":{"epic":"EURGBP","bid":0.8370,"offer":0.8371}},
		{"position":{"dealId":"P2","direction":"BUY","size":1000,"level":1.1},"market":{"epic":"EURUSD","bid":1.105,"offer":1.1051}}]}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/positions" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(body))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()
	trades, err := newTestAdapter(srv.URL).OpenTrades(context.Background())
	if err != nil || len(trades) != 2 {
		t.Fatalf("%v %v", trades, err)
	}
	eg := trades[0]
	if eg.UnrealizedPnL != -12.34 || eg.PnLCurrency != "" || eg.OpenedAt.Format("15:04") != "09:06" || eg.CurrentPrice != 0.8371 {
		t.Errorf("Capital.com's own figure, its currency and open time: %+v", eg)
	}
	if eu := trades[1]; eu.PnLCurrency != "USD" || eu.UnrealizedPnL < 4.9 || eu.UnrealizedPnL > 5.1 {
		t.Errorf("worked out without upl, in USD: %+v", eu)
	}
}

// A market deal is the position it opened: listed, closed and changed by the affected deal that OPENED, not the
// confirmation's own id. A fractional crypto size is kept as a quantity, and a sell stays a sell.
func TestCapital_PositionIDAndFractionalSizes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/api/v1/positions" && r.Method == http.MethodPost:
			_, _ = w.Write([]byte(`{"dealReference":"REF1"}`))
		case strings.HasPrefix(r.URL.Path, "/api/v1/confirms/"):
			_, _ = w.Write([]byte(`{"dealStatus":"ACCEPTED","status":"OPEN","dealId":"DEAL1","level":60882.3,` +
				`"affectedDeals":[{"dealId":"POS1","status":"OPENED"}]}`))
		case r.URL.Path == "/api/v1/positions" && r.Method == http.MethodGet:
			_, _ = w.Write([]byte(`{"positions":[{"position":{"dealId":"POS1","direction":"SELL","size":0.0001,"level":60882.3},` +
				`"market":{"epic":"BTCUSD","bid":60800,"offer":60850}}]}`))
		case r.URL.Path == "/api/v1/workingorders":
			_, _ = w.Write([]byte(`{"workingOrders":[{"workingOrderData":{"dealId":"O1","direction":"BUY","orderSize":0.5,"epic":"ETHUSD","orderType":"LIMIT","orderLevel":2000}}]}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	a := newTestAdapter(srv.URL)
	rec, err := a.placeMarketOrder(context.Background(), broker.TradeRequest{Symbol: "BTC/USD", Units: -1, Quantity: 0.0001})
	if err != nil || rec.BrokerTradeID != "POS1" {
		t.Fatalf("the position's id: %+v %v", rec, err)
	}
	trades, err := a.OpenTrades(context.Background())
	if err != nil || len(trades) != 1 || trades[0].Units != -1 || trades[0].Quantity != 0.0001 {
		t.Fatalf("a fractional sell: %+v %v", trades, err)
	}
	orders, err := a.OpenOrders(context.Background())
	if err != nil || len(orders) != 1 || orders[0].Units != 1 || orders[0].Quantity != 0.5 {
		t.Fatalf("a fractional order: %+v %v", orders, err)
	}
	if u, q := sized(20000, true); u != -20000 || q != 0 {
		t.Errorf("a whole size: %d %v", u, q)
	}
}

// A confirmation that fails at first is asked again, so a limit order comes back with the id Capital.com lists it by,
// not the temporary deal reference (2026-11-17: "limit:o_c1b…", never found again).
func TestCapitalAdapter_PlaceLimitOrder_ConfirmAskedAgain(t *testing.T) {
	var confirms atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v1/workingorders" && r.Method == http.MethodPost:
			_, _ = w.Write([]byte(`{"dealReference":"o_ref","status":"SUCCESS"}`))
		case strings.HasPrefix(r.URL.Path, "/api/v1/confirms/"):
			if confirms.Add(1) == 1 {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"errorCode":"error.not-found.dealReference"}`))
				return
			}
			_, _ = w.Write([]byte(`{"dealStatus":"ACCEPTED","dealId":"00000000-73f8-3b41"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	a := newTestAdapter(srv.URL)
	receipt, err := a.placeLimitOrder(context.Background(), broker.TradeRequest{Symbol: "GBP/CHF", Units: 1000, EntryPrice: 1.10538, StopLoss: 1.1043, TakeProfit: 1.11})
	if err != nil {
		t.Fatal(err)
	}
	if receipt.BrokerTradeID != "limit:00000000-73f8-3b41" || confirms.Load() != 2 {
		t.Fatalf("got %q after %d confirms", receipt.BrokerTradeID, confirms.Load())
	}
}
