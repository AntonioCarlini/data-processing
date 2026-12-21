package main

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/superoo7/go-gecko/v3/types"
)

type CGNameLookupTest struct {
	symbol string
	result string
	found  bool
}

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

type DatePriceInfo struct {
	dateTime string
	price    float32
}

type TestAndResults struct {
	name      string
	testcases []DatePriceInfo
	results   map[string]float32
	success   bool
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

func TestMakePenniesFromGBP(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected int
		wantErr  bool
	}{
		{"whole pounds", "12", 1200, false},
		{"two decimal places", "12.34", 1234, false},
		{"one decimal place", "12.3", 1230, false},
		{"no pounds", ".45", 45, false},
		{"no pennies", "12.", 1200, false},
		{"zero", "0", 0, false},
		{"negative pounds", "-12", -1200, false},
		{"negative amount", "-12.34", -1234, false},
		{"negative one decimal place", "-12.3", -1230, false},
		{"negative no pounds", "-.45", -45, false},
		{"excess decimal places are truncated", "12.345", 1234, false},
		{"negative excess decimal places are truncated", "-12.345", -1234, false},
		{"empty pounds and pennies", ".", 0, false},
		{"invalid pounds", "abc.12", 0, true},
		{"invalid pennies", "12.ab", 0, true},
		{"multiple decimal separators", "12.34.56", 0, true},
		{"invalid negative pounds", "-abc.12", 0, true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := makePenniesFromGBP(test.input)

			if test.wantErr {
				if err == nil {
					t.Fatalf("makePenniesFromGBP(%q): expected an error", test.input)
				}
				return
			}

			if err != nil {
				t.Fatalf("makePenniesFromGBP(%q): unexpected error: %v", test.input, err)
			}

			if got != test.expected {
				t.Errorf("makePenniesFromGBP(%q) = %d, want %d",
					test.input, got, test.expected)
			}
		})
	}
}

func TestCalculateSpendAsString(t *testing.T) {
	tests := []struct {
		name    string
		amount  string
		fee     string
		want    string
		wantErr bool
	}{
		{
			name:   "amount only",
			amount: "12.34",
			fee:    "0",
			want:   "12.34",
		},
		{
			name:   "amount and fee",
			amount: "12.34",
			fee:    "0.25",
			want:   "12.59",
		},
		{
			name:   "whole pounds",
			amount: "12",
			fee:    "1",
			want:   "13.00",
		},
		{
			name:   "negative Kraken amount and fee",
			amount: "-12.34",
			fee:    "-0.25",
			want:   "12.59",
		},
		{
			name:   "negative amount and positive fee",
			amount: "-12.34",
			fee:    "0.25",
			want:   "12.59",
		},
		{
			name:   "zero amount and fee",
			amount: "0",
			fee:    "0",
			want:   "0.00",
		},
		{
			name:    "invalid amount",
			amount:  "abc",
			fee:     "0.25",
			wantErr: true,
		},
		{
			name:    "invalid fee",
			amount:  "12.34",
			fee:     "abc",
			wantErr: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			spend := ledger{
				amount: test.amount,
				fee:    test.fee,
			}

			got, err := calculateSpendAsString(spend)

			if test.wantErr {
				if err == nil {
					t.Fatalf("calculateSpendAsString(): expected an error")
				}
				return
			}

			if err != nil {
				t.Fatalf("calculateSpendAsString(): unexpected error: %v", err)
			}

			if got != test.want {
				t.Errorf("calculateSpendAsString() = %q, want %q",
					got, test.want)
			}
		})
	}
}

func TestConvertKrakenTimeToUKTime(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    string
		wantErr bool
	}{
		{
			name:  "winter GMT",
			input: "2021-01-15 12:00:00",
			want:  "2021-01-15 12:00:00",
		},
		{
			name:  "summer BST",
			input: "2021-07-15 12:00:00",
			want:  "2021-07-15 13:00:00",
		},
		{
			name:  "spring transition before BST",
			input: "2021-03-28 00:30:00",
			want:  "2021-03-28 00:30:00",
		},
		{
			name:  "spring transition after BST",
			input: "2021-03-28 01:30:00",
			want:  "2021-03-28 02:30:00",
		},
		{
			name:  "autumn transition before GMT",
			input: "2021-10-31 00:30:00",
			want:  "2021-10-31 01:30:00",
		},
		{
			name:  "autumn transition after GMT",
			input: "2021-10-31 01:30:00",
			want:  "2021-10-31 01:30:00",
		},
		{
			name:    "invalid date",
			input:   "not-a-date",
			wantErr: true,
		},
		{
			name:    "incorrect format",
			input:   "2021-01-15",
			wantErr: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := convertKrakenTimeToUKTime(test.input)

			if test.wantErr {
				if err == nil {
					t.Fatalf("convertKrakenTimeToUKTime(%q): expected an error",
						test.input)
				}
				return
			}

			if err != nil {
				t.Fatalf("convertKrakenTimeToUKTime(%q): unexpected error: %v",
					test.input, err)
			}

			if got != test.want {
				t.Errorf("convertKrakenTimeToUKTime(%q) = %q, want %q",
					test.input, got, test.want)
			}
		})
	}
}

func TestAreRowValuesAcceptable(t *testing.T) {
	validEntry := ledger{
		row:    1,
		refid:  "REF123",
		time:   "2021-10-21 12:00:00",
		format: "deposit",
		aclass: "currency",
		asset:  "XXBT",
		amount: "1.0",
		fee:    "0",
	}

	tests := []struct {
		name  string
		entry ledger
		want  bool
	}{
		{"valid entry", validEntry, true},

		{"missing refid", func() ledger {
			e := validEntry
			e.refid = ""
			return e
		}(), false},

		{"missing time", func() ledger {
			e := validEntry
			e.time = ""
			return e
		}(), false},

		{"missing format", func() ledger {
			e := validEntry
			e.format = ""
			return e
		}(), false},

		{"missing asset", func() ledger {
			e := validEntry
			e.asset = ""
			return e
		}(), false},

		{"missing amount", func() ledger {
			e := validEntry
			e.amount = ""
			return e
		}(), false},

		{"missing fee", func() ledger {
			e := validEntry
			e.fee = ""
			return e
		}(), false},

		{"invalid asset class", func() ledger {
			e := validEntry
			e.aclass = "other"
			return e
		}(), false},

		{"subtype on deposit", func() ledger {
			e := validEntry
			e.subtype = "reward"
			return e
		}(), false},

		{"subtype on earn", func() ledger {
			e := validEntry
			e.format = "earn"
			e.subtype = "reward"
			return e
		}(), true},

		{"subtype on transfer", func() ledger {
			e := validEntry
			e.format = "transfer"
			e.subtype = "spottostaking"
			return e
		}(), true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := areRowValuesAcceptable(test.entry)
			if got != test.want {
				t.Errorf("areRowValuesAcceptable() = %t, want %t",
					got, test.want)
			}
		})
	}
}

func TestIsFiatCurrency(t *testing.T) {
	tests := []struct {
		currency string
		want     bool
	}{
		{"ZGBP", true},
		{"ZEUR", true},
		{"EUR.HOLD", true},
		{"GBP", false},
		{"EUR", false},
		{"BTC", false},
		{"", false},
	}

	for _, test := range tests {
		t.Run(test.currency, func(t *testing.T) {
			got := isFiatCurrency(test.currency)
			if got != test.want {
				t.Errorf("isFiatCurrency(%q) = %t, want %t",
					test.currency, got, test.want)
			}
		})
	}
}

func TestSlicesEqual(t *testing.T) {
	tests := []struct {
		name string
		a    []string
		b    []string
		want bool
	}{
		{"equal slices", []string{"a", "b"}, []string{"a", "b"}, true},
		{"different values", []string{"a", "b"}, []string{"a", "c"}, false},
		{"different lengths", []string{"a"}, []string{"a", "b"}, false},
		{"both empty", []string{}, []string{}, true},
		{"nil and empty", nil, []string{}, true},
		{"both nil", nil, nil, true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := testSlicesEqual(test.a, test.b)
			if got != test.want {
				t.Errorf("testSlicesEqual() = %t, want %t",
					got, test.want)
			}
		})
	}
}

func TestConvertTransactionsInputValidation(t *testing.T) {
	header := []string{
		"txid", "refid", "time", "type", "subtype", "aclass",
		"subclass", "asset", "wallet", "amount", "fee", "balance",
	}

	tests := []struct {
		name    string
		input   [][]string
		wantErr string
	}{
		{
			name:    "empty input",
			input:   [][]string{},
			wantErr: "input CSV is empty",
		},
		{
			name: "incorrect header",
			input: [][]string{
				{
					"txid", "refid", "time", "format", "subtype", "aclass",
					"subclass", "asset", "wallet", "amount", "fee", "balance",
				},
			},
			wantErr: "input CSV header does not match",
		},
		{
			name: "row with too few columns",
			input: [][]string{
				header,
				{"tx1", "ref1", "2021-10-21 12:00:00", "deposit"},
			},
			wantErr: "row 2: expected 12 columns, found 4",
		},
		{
			name: "row with too many columns",
			input: [][]string{
				header,
				{
					"tx1", "ref1", "2021-10-21 12:00:00", "deposit",
					"", "currency", "crypto", "BTC", "spot",
					"1", "0", "1", "unexpected",
				},
			},
			wantErr: "row 2: expected 12 columns, found 13",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := convertTransactions(test.input)

			if err == nil {
				t.Fatalf("convertTransactions() returned no error; wanted %q",
					test.wantErr)
			}

			if !strings.Contains(err.Error(), test.wantErr) {
				t.Errorf("convertTransactions() error = %q, want it to contain %q",
					err.Error(), test.wantErr)
			}
		})
	}
}

func TestConvertTransactionsInvalidTimestamp(t *testing.T) {
	header := []string{
		"txid", "refid", "time", "type", "subtype", "aclass",
		"subclass", "asset", "wallet", "amount", "fee", "balance",
	}

	input := [][]string{
		header,
		{
			"tx1", "ref1", "not-a-date", "deposit", "", "currency",
			"crypto", "BTC", "spot", "1", "0", "1",
		},
	}

	_, err := convertTransactions(input)
	if err == nil {
		t.Fatal("convertTransactions() returned no error for invalid timestamp")
	}

	want := `row 2: cannot parse Kraken time "not-a-date"`
	if !strings.Contains(err.Error(), want) {
		t.Errorf("error = %q, want it to contain %q", err.Error(), want)
	}
}

func TestConvertTransactionsInvalidRowValues(t *testing.T) {
	header := []string{
		"txid", "refid", "time", "type", "subtype", "aclass",
		"subclass", "asset", "wallet", "amount", "fee", "balance",
	}

	input := [][]string{
		header,
		{
			"tx1", "ref1", "2021-10-21 12:00:00", "staking", "",
			"invalid", "crypto", "BTC.S", "spot", "1", "0", "1",
		},
	}

	output, err := convertTransactions(input)
	if err != nil {
		t.Fatalf("convertTransactions() returned unexpected error: %v", err)
	}

	foundBadData := false
	for _, row := range output {
		if len(row) > 0 && row[0] == "**BAD DATA**" {
			foundBadData = true
			break
		}
	}

	if !foundBadData {
		t.Error("expected output to contain a **BAD DATA** row")
	}
}

func TestConvertTransactionsDeposits(t *testing.T) {
	header := []string{
		"txid", "refid", "time", "type", "subtype", "aclass",
		"subclass", "asset", "wallet", "amount", "fee", "balance",
	}

	tests := []struct {
		name       string
		asset      string
		amount     string
		wantType   string
		wantOutput bool
	}{
		{
			name:       "Bitcoin deposit",
			asset:      "XXBT",
			amount:     "0.5",
			wantType:   "TRANSFER-IN",
			wantOutput: true,
		},
		{
			name:       "GBP deposit ignored",
			asset:      "ZGBP",
			amount:     "100",
			wantOutput: false,
		},
		{
			name:       "EUR deposit ignored",
			asset:      "ZEUR",
			amount:     "100",
			wantOutput: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			input := [][]string{
				header,
				{
					"tx1", "ref1", "2021-10-21 12:00:00", "deposit", "",
					"currency", "crypto", test.asset, "spot",
					test.amount, "0", test.amount,
				},
			}

			output, err := convertTransactions(input)
			if err != nil {
				t.Fatalf("convertTransactions() returned unexpected error: %v", err)
			}

			found := false
			for _, row := range output {
				if len(row) > 0 && row[len(row)-1] == test.wantType {
					found = true
					break
				}
			}

			if found != test.wantOutput {
				t.Errorf("TRANSFER-IN found = %t, want %t; output = %#v",
					found, test.wantOutput, output)
			}
		})
	}
}

func TestConvertTransactionsUnsupportedTypes(t *testing.T) {
	header := []string{
		"txid", "refid", "time", "type", "subtype", "aclass",
		"subclass", "asset", "wallet", "amount", "fee", "balance",
	}

	tests := []struct {
		name    string
		format  string
		subtype string
	}{
		{name: "withdrawal", format: "withdrawal"},
		{name: "trade", format: "trade"},
		{name: "margin trade", format: "margin trade"},
		{name: "rollover", format: "rollover"},
		{name: "adjustment", format: "adjustment"},
		{name: "settled", format: "settled"},
		{name: "reward", format: "reward"},
		{name: "sale", format: "sale"},
		{name: "unknown transfer subtype", format: "transfer", subtype: "unknown"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			input := [][]string{
				header,
				{
					"tx1", "ref1", "2021-10-21 12:00:00",
					test.format, test.subtype, "currency", "crypto",
					"XXBT", "spot", "0.5", "0", "0.5",
				},
			}

			_, err := convertTransactions(input)
			if err == nil {
				t.Fatal("convertTransactions() returned no error; want unsupported transaction error")
			}
		})
	}
}

func TestConvertTransactionsIgnoredTypes(t *testing.T) {
	header := []string{
		"txid", "refid", "time", "type", "subtype", "aclass",
		"subclass", "asset", "wallet", "amount", "fee", "balance",
	}

	tests := []struct {
		name    string
		format  string
		subtype string
	}{
		{
			name:    "spot to staking transfer",
			format:  "transfer",
			subtype: "spottostaking",
		},
		{
			name:    "staking from spot transfer",
			format:  "transfer",
			subtype: "stakingfromspot",
		},
		{
			name:    "earn migration",
			format:  "earn",
			subtype: "migration",
		},
		{
			name:    "earn deallocation",
			format:  "earn",
			subtype: "deallocation",
		},
		{
			name:   "unknown transaction format",
			format: "unknown",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			input := [][]string{
				header,
				{
					"tx1", "ref1", "2021-10-21 12:00:00",
					test.format, test.subtype, "currency", "crypto",
					"XXBT", "spot", "0.5", "0", "0.5",
				},
			}

			output, err := convertTransactions(input)
			if err != nil {
				t.Fatalf("convertTransactions() returned unexpected error: %v", err)
			}

			if len(output) != 0 {
				t.Errorf("convertTransactions() output = %#v, want no transactions", output)
			}
		})
	}
}

func TestConvertTransactionsUnmatchedSpend(t *testing.T) {
	header := []string{
		"txid", "refid", "time", "type", "subtype", "aclass",
		"subclass", "asset", "wallet", "amount", "fee", "balance",
	}

	input := [][]string{
		header,
		{
			"tx1", "ref1", "2021-10-21 12:00:00",
			"spend", "", "currency", "crypto",
			"XXBT", "spot", "-0.5", "0", "0",
		},
	}

	_, err := convertTransactions(input)
	if err != nil {
		t.Fatalf("convertTransactions() returned unexpected error: %v", err)
	}
}
