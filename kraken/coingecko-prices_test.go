package main

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/superoo7/go-gecko/v3/types"
)

// Checks ConvertCoinSymbolToCoingeckoCoinName
func TestCoinNameConversion(t *testing.T) {
	var Tests = []CGNameLookupTest{
		{"BTC", "bitcoin", true},
		{"ImadeThisUp", "", false},
		{"ETH", "ethereum", true},
		{"FLOW", "flow", true},
		{"ADA", "cardano", true},
	}

	for _, test := range Tests {
		result, found := ConvertCoinSymbolToCoingeckoCoinName(test.symbol)
		if (result != test.result) || (found != test.found) {
			t.Errorf("Converted %q, got %q/%t but wanted %q/%t", test.symbol, result, found, test.result, test.found)
		}
	}
}

// Checks ConvertTimePriceHistoryToDailyPriceHistory
func TestConvertToPriceHistory(t *testing.T) {
	// Case 1: Normal case, a few days in a row, some needing an average, all one day apart
	var Test1 = []DatePriceInfo{
		{"2021-10-21 09:00:01", 32000.00},
		{"2021-10-21 12:00:01", 31000.00},
		{"2021-10-21 18:00:01", 33000.00},
		{"2021-10-22 18:00:01", 35000.00},
		{"2021-10-23 09:00:01", 35000.00},
		{"2021-10-23 12:00:01", 37000.00},
		{"2021-10-23 18:00:01", 39000.00},
		{"2021-10-23 20:00:01", 41000.00},
	}
	var ExpectedTestResult1 = map[string]float32{
		"2021-10-21": 32000.00,
		"2021-10-22": 35000.00,
		"2021-10-23": 38000.00,
	}

	// Case 2: Normal case, a few days in a row, some 1 day apart, some 2 days apart
	var Test2 = []DatePriceInfo{
		{"2021-10-21 09:00:01", 32000.00},
		{"2021-10-22 18:00:01", 35000.00},
		{"2021-10-23 20:00:01", 41000.00},
		{"2021-10-25 07:00:01", 31000.00},
		{"2021-10-27 18:00:01", 51000.00},
		{"2021-10-28 11:00:01", 49000.00},
	}
	var ExpectedTestResult2 = map[string]float32{
		"2021-10-21": 32000.00,
		"2021-10-22": 35000.00,
		"2021-10-23": 41000.00,
		"2021-10-25": 31000.00,
		"2021-10-27": 51000.00,
		"2021-10-28": 49000.00,
	}

	// Case 3: Failure case, a few days in a row, some 1 day apart, some 2 days apart, one gap of more than 2 days
	var Test3 = []DatePriceInfo{
		{"2021-10-21 09:00:01", 32000.00},
		{"2021-10-22 18:00:01", 35000.00},
		{"2021-10-23 20:00:01", 41000.00},
		{"2021-10-26 07:00:01", 31000.00}, // 3-day gap
		{"2021-10-27 18:00:01", 51000.00},
		{"2021-10-28 11:00:01", 49000.00},
	}
	var ExpectedTestResult3 = map[string]float32{
		"2021-10-21": 32000.00,
		"2021-10-22": 35000.00,
		"2021-10-23": 41000.00,
		"2021-10-25": 31000.00,
		"2021-10-27": 51000.00,
		"2021-10-28": 49000.00,
	}

	// Case 4: Normal case, a few days in a row, crosses a year boundary, all one day apart
	var Test4 = []DatePriceInfo{
		{"2021-12-21 09:00:01", 32000.00},
		{"2021-12-22 18:00:01", 35000.00},
		{"2021-12-23 20:00:01", 41000.00},
		{"2021-12-24 07:00:01", 31000.00},
		{"2021-12-25 18:00:01", 51000.00},
		{"2021-12-26 11:00:01", 49000.00},
		{"2021-12-27 14:00:01", 49000.00},
		{"2021-12-28 15:00:01", 50000.00},
		{"2021-12-29 13:00:01", 51000.00},
		{"2021-12-30 12:00:01", 48000.00},
		{"2021-12-31 07:00:01", 37000.00}, // End of year
		{"2022-01-01 11:00:01", 35000.00}, // Start of new year
		{"2022-01-02 01:00:01", 100000.00},
		{"2022-01-03 23:00:01", 7000.00},
	}
	var ExpectedTestResult4 = map[string]float32{
		"2021-12-21": 32000.00,
		"2021-12-22": 35000.00,
		"2021-12-23": 41000.00,
		"2021-12-24": 31000.00,
		"2021-12-25": 51000.00,
		"2021-12-26": 49000.00,
		"2021-12-27": 49000.00,
		"2021-12-28": 50000.00,
		"2021-12-29": 51000.00,
		"2021-12-30": 48000.00,
		"2021-12-31": 37000.00, // End of year
		"2022-01-01": 35000.00, // Start of new year
		"2022-01-02": 100000.00,
		"2022-01-03": 7000.00,
	}

	// Case 5: Normal case, a few days in a row, crosses a year boundary, all one day apart except year boundary which is DEC-30, JAN-01
	var Test5 = []DatePriceInfo{
		{"2021-12-27 14:00:01", 49000.00},
		{"2021-12-28 15:00:01", 50000.00},
		{"2021-12-29 13:00:01", 51000.00},
		{"2021-12-30 12:00:01", 48000.00},
		{"2022-01-01 11:00:01", 35000.00}, // Start of new year
		{"2022-01-02 01:00:01", 100000.00},
		{"2022-01-03 23:00:01", 7000.00},
	}
	var ExpectedTestResult5 = map[string]float32{
		"2021-12-27": 49000.00,
		"2021-12-28": 50000.00,
		"2021-12-29": 51000.00,
		"2021-12-30": 48000.00,
		"2022-01-01": 35000.00, // Start of new year
		"2022-01-02": 100000.00,
		"2022-01-03": 7000.00,
	}

	// Case 6: Normal case, a few days in a row, crosses a year boundary, all one day apart except year boundary which is DEC-31, JAN-02
	var Test6 = []DatePriceInfo{
		{"2021-12-27 14:00:01", 49000.00},
		{"2021-12-28 15:00:01", 50000.00},
		{"2021-12-29 13:00:01", 51000.00},
		{"2021-12-30 12:00:01", 48000.00},
		{"2021-12-31 07:00:01", 37000.00},
		{"2022-01-02 11:00:02", 35000.00},
		{"2022-01-03 23:00:01", 7000.00},
	}
	var ExpectedTestResult6 = map[string]float32{
		"2021-12-27": 49000.00,
		"2021-12-28": 50000.00,
		"2021-12-29": 51000.00,
		"2021-12-30": 48000.00,
		"2021-12-31": 37000.00,
		"2022-01-02": 35000.00, // Start of new year
		"2022-01-03": 7000.00,
	}

	// Case 7: Failure case, a few days in a row, crosses a year boundary, all one day apart except year boundary which is DEC-30, JAN-02
	var Test7 = []DatePriceInfo{
		{"2021-12-27 14:00:01", 49000.00},
		{"2021-12-28 15:00:01", 50000.00},
		{"2021-12-29 13:00:01", 51000.00},
		{"2021-12-30 12:00:01", 48000.00},
		{"2022-01-02 11:00:02", 35000.00}, // Start of new year
		{"2022-01-03 23:00:01", 7000.00},
	}
	var ExpectedTestResult7 = map[string]float32{
		"2021-12-27": 49000.00,
		"2021-12-28": 50000.00,
		"2021-12-29": 51000.00,
		"2021-12-30": 48000.00,
		"2022-01-02": 35000.00, // Start of new year
		"2022-01-03": 7000.00,
	}

	// Case 8: Failure case, a few days in a row, all one day apart but one entry steps back one day
	var Test8 = []DatePriceInfo{
		{"2021-12-21 09:00:01", 32000.00},
		{"2021-12-22 18:00:01", 35000.00},
		{"2021-12-23 20:00:01", 41000.00},
		{"2021-12-24 07:00:01", 31000.00},
		{"2021-12-25 18:00:01", 51000.00},
		{"2021-12-26 11:00:01", 49000.00},
		{"2021-12-27 14:00:01", 49000.00},
		{"2021-12-26 15:00:01", 50000.00}, // Goes backwards
		{"2021-12-29 13:00:01", 51000.00},
		{"2021-12-30 12:00:01", 48000.00},
		{"2021-12-31 07:00:01", 37000.00},
		{"2022-01-01 11:00:01", 35000.00},
		{"2022-01-02 01:00:01", 100000.00},
		{"2022-01-03 23:00:01", 7000.00},
	}
	var ExpectedTestResult8 = map[string]float32{
		"2021-12-21": 32000.00,
		"2021-12-22": 35000.00,
		"2021-12-23": 41000.00,
		"2021-12-24": 31000.00,
		"2021-12-25": 51000.00,
		"2021-12-26": 49000.00,
		"2021-12-27": 49000.00,
		"2021-12-28": 50000.00,
		"2021-12-29": 51000.00,
		"2021-12-30": 48000.00,
		"2021-12-31": 37000.00, // End of year
		"2022-01-01": 35000.00, // Start of new year
		"2022-01-02": 100000.00,
		"2022-01-03": 7000.00,
	}
	var allTests = []TestAndResults{
		{"Test 1", Test1, ExpectedTestResult1, true},
		{"Test 2", Test2, ExpectedTestResult2, true},
		{"Test 3", Test3, ExpectedTestResult3, false},
		{"Test 4", Test4, ExpectedTestResult4, true},
		{"Test 5", Test5, ExpectedTestResult5, true},
		{"Test 6", Test6, ExpectedTestResult6, true},
		{"Test 7", Test7, ExpectedTestResult7, false},
		{"Test 8", Test8, ExpectedTestResult8, false},
	}

	var verbose bool = false // Set to true to make ConvertTimePriceHistoryToDailyPriceHistory display internal state
	var TestData []types.ChartItem

	for _, test := range allTests {
		TestData = nil
		if verbose {
			fmt.Printf("Starting %q\n", test.name)
		}
		for _, v := range test.testcases {
			tm, err := time.Parse("2006-01-02 15:04:05", v.dateTime)
			if err != nil {
				t.Errorf("Error in %q preparing date %q: %q", test.name, v.dateTime, err)
			}
			TestData = append(TestData, types.ChartItem([2]float32{float32(tm.Unix() * 1000), v.price}))
		}
		result, err := ConvertTimePriceHistoryToDailyPriceHistory(TestData, verbose)
		if (test.success) && (err != nil) {
			t.Errorf("Error in %q should succeed but error reported: %q", test.name, err)
		} else if (!test.success) && (err == nil) {
			t.Errorf("Error in %q should fail but no error reported", test.name)
		} else if err == nil {
			// Here there is (correctly) no error reported so the resulting map
			// must exactly match expectations
			if verbose {
				for k, v := range result {
					fmt.Printf("%q  -> %0.04f\n", k, v)
				}
			}
			eq := reflect.DeepEqual(result, test.results)
			if !eq {
				t.Errorf("Error in %q result not as expected", test.name)
			}
		}
	}
}

func TestLookupHistoricalTokenValueInBulk(t *testing.T) {
	originalPrices := perCoinHistoricalPrices
	originalFill := fillInWithLookups
	t.Cleanup(func() {
		perCoinHistoricalPrices = originalPrices
		fillInWithLookups = originalFill
	})

	fillInWithLookups = false
	perCoinHistoricalPrices = map[string]map[string]float32{
		"BTC": {
			"2021-10-20": 100,
			"2021-10-22": 120,
			"2021-10-23": 130,
		},
	}

	t.Run("cached price", func(t *testing.T) {
		got, err := LookupHistoricalTokenValueInBulk("BTC", "2021-10-23 12:00:00", false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != 130 {
			t.Errorf("price = %f, want 130", got)
		}
	})

	t.Run("interpolate missing day", func(t *testing.T) {
		got, err := LookupHistoricalTokenValueInBulk("BTC", "2021-10-21 12:00:00", false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != 110 {
			t.Errorf("price = %f, want 110", got)
		}

		if cached := perCoinHistoricalPrices["BTC"]["2021-10-21"]; cached != 110 {
			t.Errorf("interpolated price was not cached: %f", cached)
		}
	})

	t.Run("missing previous day", func(t *testing.T) {
		perCoinHistoricalPrices["BTC"] = map[string]float32{
			"2021-10-22": 120,
		}

		_, err := LookupHistoricalTokenValueInBulk("BTC", "2021-10-21 12:00:00", false)
		if err == nil {
			t.Fatal("expected error when previous day's price is missing")
		}
	})

	t.Run("missing next day", func(t *testing.T) {
		perCoinHistoricalPrices["BTC"] = map[string]float32{
			"2021-10-20": 100,
		}

		_, err := LookupHistoricalTokenValueInBulk("BTC", "2021-10-21 12:00:00", false)
		if err == nil {
			t.Fatal("expected error when next day's price is missing")
		}
	})

	t.Run("unknown symbol", func(t *testing.T) {
		_, err := LookupHistoricalTokenValueInBulk("NOT-A-COIN", "2021-10-21 12:00:00", false)
		if err == nil || !strings.Contains(err.Error(), "Unrecognised symbol") {
			t.Errorf("error = %v, want unrecognised symbol error", err)
		}
	})

	t.Run("invalid date", func(t *testing.T) {
		perCoinHistoricalPrices["BTC"] = map[string]float32{
			"2021-10-20": 100,
			"2021-10-22": 120,
		}

		_, err := LookupHistoricalTokenValueInBulk("BTC", "not-a-date", false)
		if err == nil {
			t.Fatal("expected error for invalid date")
		}
	})
}

func TestLookupCoinValueAtGivenTimeValidation(t *testing.T) {
	t.Run("unknown symbol", func(t *testing.T) {
		_, err := LookupCoinValueAtGivenTime("NOT-A-COIN", "2021-10-21 12:00:00")
		if err == nil || !strings.Contains(err.Error(), "Unrecognised symbol") {
			t.Errorf("error = %v, want unrecognised symbol error", err)
		}
	})

	t.Run("invalid date", func(t *testing.T) {
		_, err := LookupCoinValueAtGivenTime("BTC", "not-a-date")
		if err == nil || !strings.Contains(err.Error(), "unparseable date") {
			t.Errorf("error = %v, want unparseable date error", err)
		}
	})
}

func TestSetDaysOfPriceHistoryToRequest(t *testing.T) {
	original := daysOfPriceHistory
	t.Cleanup(func() {
		daysOfPriceHistory = original
	})

	SetDaysOfPriceHistoryToRequest(123)
	if daysOfPriceHistory != 123 {
		t.Errorf("daysOfPriceHistory = %d, want 123", daysOfPriceHistory)
	}
}

func TestRateLimitCoinGeckoApiCallsTrimsOldEntries(t *testing.T) {
	original := cgApiCallTimes
	t.Cleanup(func() {
		cgApiCallTimes = original
	})

	now := time.Now().Unix()
	cgApiCallTimes = []int64{
		now - 120,
		now - 61,
	}

	RateLimitCoinGeckoApiCalls(false)

	if len(cgApiCallTimes) != 1 {
		t.Fatalf("cgApiCallTimes has %d entries, want 1", len(cgApiCallTimes))
	}

	if cgApiCallTimes[0] < now || cgApiCallTimes[0] > time.Now().Unix() {
		t.Errorf("remaining call timestamp = %d, want current time", cgApiCallTimes[0])
	}
}

func TestConvertTimePriceHistoryEmpty(t *testing.T) {
	_, err := ConvertTimePriceHistoryToDailyPriceHistory(
		[]types.ChartItem{}, false,
	)
	if err == nil {
		t.Fatal("expected error for empty price history")
	}
}

func TestFetchCoinPrices(t *testing.T) {
	originalFetch := fetchCoinGeckoMarketChart
	originalCallTimes := cgApiCallTimes
	t.Cleanup(func() {
		fetchCoinGeckoMarketChart = originalFetch
		cgApiCallTimes = originalCallTimes
	})

	t.Run("successful response", func(t *testing.T) {
		cgApiCallTimes = nil

		called := false
		fetchCoinGeckoMarketChart = func(coin string, days int) ([]types.ChartItem, error) {
			called = true

			if coin != "bitcoin" {
				t.Errorf("coin = %q, want %q", coin, "bitcoin")
			}
			if days != 30 {
				t.Errorf("days = %d, want 30", days)
			}

			return []types.ChartItem{
				{float32(time.Date(2021, 10, 21, 9, 0, 0, 0, time.UTC).UnixMilli()), 100},
				{float32(time.Date(2021, 10, 21, 18, 0, 0, 0, time.UTC).UnixMilli()), 120},
				{float32(time.Date(2021, 10, 22, 12, 0, 0, 0, time.UTC).UnixMilli()), 140},
			}, nil
		}

		got, err := FetchCoinPrices("bitcoin", 30, false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !called {
			t.Fatal("market chart function was not called")
		}

		want := map[string]float32{
			"2021-10-21": 110,
			"2021-10-22": 140,
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("prices = %#v, want %#v", got, want)
		}
	})

	t.Run("API error", func(t *testing.T) {
		cgApiCallTimes = nil

		fetchCoinGeckoMarketChart = func(string, int) ([]types.ChartItem, error) {
			return nil, fmt.Errorf("test API failure")
		}

		got, err := FetchCoinPrices("bitcoin", 30, false)
		if err == nil {
			t.Fatal("expected an error")
		}
		if got != nil {
			t.Errorf("prices = %#v, want nil", got)
		}
		if !strings.Contains(err.Error(), "test API failure") {
			t.Errorf("error = %q, want it to contain the API error", err)
		}
	})
}

func TestLookupCoinValueAtGivenTimeSuccess(t *testing.T) {
	originalLookup := lookupCoinGeckoHistoricalPrice
	originalCallTimes := cgApiCallTimes
	t.Cleanup(func() {
		lookupCoinGeckoHistoricalPrice = originalLookup
		cgApiCallTimes = originalCallTimes
	})

	cgApiCallTimes = nil

	called := false
	lookupCoinGeckoHistoricalPrice = func(coin string, date string) (float32, error) {
		called = true

		if coin != "bitcoin" {
			t.Errorf("coin = %q, want %q", coin, "bitcoin")
		}
		if date != "21-10-2021 12:34:56" {
			t.Errorf("date = %q, want %q", date, "21-10-2021 12:34:56")
		}

		return 61234.5, nil
	}

	got, err := LookupCoinValueAtGivenTime("BTC", "2021-10-21 12:34:56")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !called {
		t.Fatal("historical price function was not called")
	}
	if got != 61234.5 {
		t.Errorf("price = %f, want 61234.5", got)
	}
}
