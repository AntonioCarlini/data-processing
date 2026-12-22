package main

import (
	"encoding/csv"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

type CGNameLookupTest struct {
	symbol string
	result string
	found  bool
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

func writeTestCSV(t *testing.T, filename string, rows [][]string) {
	t.Helper()

	f, err := os.Create(filename)
	if err != nil {
		t.Fatalf("os.Create(%q): %v", filename, err)
	}

	w := csv.NewWriter(f)
	w.WriteAll(rows)
	if err := w.Error(); err != nil {
		f.Close()
		t.Fatalf("writing %q: %v", filename, err)
	}

	if err := f.Close(); err != nil {
		t.Fatalf("closing %q: %v", filename, err)
	}
}

func TestReadTransactions(t *testing.T) {
	dir := t.TempDir()

	validFile := filepath.Join(dir, "valid.csv")
	writeTestCSV(t, validFile, [][]string{
		{"txid", "refid"},
		{"tx1", "ref1"},
	})

	got, err := readTransactions(validFile)
	if err != nil {
		t.Fatalf("readTransactions() returned unexpected error: %v", err)
	}

	want := [][]string{
		{"txid", "refid"},
		{"tx1", "ref1"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("readTransactions() = %#v, want %#v", got, want)
	}

	t.Run("missing file", func(t *testing.T) {
		_, err := readTransactions(filepath.Join(dir, "missing.csv"))
		if err == nil {
			t.Fatal("readTransactions() returned no error for missing file")
		}
	})

	t.Run("malformed CSV", func(t *testing.T) {
		filename := filepath.Join(dir, "malformed.csv")
		if err := os.WriteFile(filename, []byte("\"unterminated"), 0600); err != nil {
			t.Fatal(err)
		}

		_, err := readTransactions(filename)
		if err == nil {
			t.Fatal("readTransactions() returned no error for malformed CSV")
		}
	})
}

func TestWriteConvertedTransactions(t *testing.T) {
	dir := t.TempDir()
	filename := filepath.Join(dir, "output.csv")

	input := [][]string{
		{"BTC", "Data for a fixed currency"},
		{"", "Kraken", "2021-10-21", "0.5", "TRANSFER-IN"},
	}

	if err := writeConvertedTransactions(filename, input); err != nil {
		t.Fatalf("writeConvertedTransactions() returned unexpected error: %v", err)
	}

	f, err := os.Open(filename)
	if err != nil {
		t.Fatalf("could not open written CSV: %v", err)
	}
	defer f.Close()

	reader := csv.NewReader(f)
	reader.FieldsPerRecord = -1

	got, err := reader.ReadAll()
	if err != nil {
		t.Fatalf("could not read written CSV: %v", err)
	}

	if !reflect.DeepEqual(got, input) {
		t.Errorf("written CSV = %#v, want %#v", got, input)
	}

	t.Run("cannot create output file", func(t *testing.T) {
		badFilename := filepath.Join(dir, "missing", "output.csv")
		if err := writeConvertedTransactions(badFilename, input); err == nil {
			t.Fatal("writeConvertedTransactions() returned no error")
		}
	})
}

func TestLoadPriceDataForCoin(t *testing.T) {
	tests := []struct {
		name    string
		rows    [][]string
		wantErr string
	}{
		{
			name: "valid data",
			rows: [][]string{
				{"date", "price"},
				{"2021-10-21 00:00:00 UTC", "123.45"},
			},
		},
		{
			name: "too few columns",
			rows: [][]string{
				{"date"},
				{"2021-10-21 00:00:00 UTC"},
			},
			wantErr: "expected at least 2 columns",
		},
		{
			name: "invalid date",
			rows: [][]string{
				{"date", "price"},
				{"not-a-date", "123.45"},
			},
			wantErr: "invalid date",
		},
		{
			name: "invalid price",
			rows: [][]string{
				{"date", "price"},
				{"2021-10-21 00:00:00 UTC", "not-a-price"},
			},
			wantErr: "invalid price",
		},
		{
			name: "duplicate date",
			rows: [][]string{
				{"date", "price"},
				{"2021-10-21 00:00:00 UTC", "123.45"},
				{"2021-10-21 12:00:00 UTC", "124.45"},
			},
			wantErr: "duplicate cache value",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			original := coinHistoricalPrices
			coinHistoricalPrices = make(map[string]float32)
			t.Cleanup(func() {
				coinHistoricalPrices = original
			})

			filename := filepath.Join(t.TempDir(), "prices.csv")
			writeTestCSV(t, filename, test.rows)

			err := loadPriceDataForCoin("btc", filename)

			if test.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("error = %v, want it to contain %q", err, test.wantErr)
				}
				return
			}

			if err != nil {
				t.Fatalf("loadPriceDataForCoin() returned unexpected error: %v", err)
			}

			if got := coinHistoricalPrices["btc@2021-10-21"]; got != 123.45 {
				t.Errorf("loaded price = %f, want 123.45", got)
			}
		})
	}

	t.Run("missing file", func(t *testing.T) {
		original := coinHistoricalPrices
		coinHistoricalPrices = make(map[string]float32)
		t.Cleanup(func() {
			coinHistoricalPrices = original
		})

		err := loadPriceDataForCoin("btc", filepath.Join(t.TempDir(), "missing.csv"))
		if err == nil {
			t.Fatal("loadPriceDataForCoin() returned no error for missing file")
		}
	})
}

func TestLoadPriceData(t *testing.T) {
	dir := t.TempDir()

	coins := []string{
		"ada", "avax", "axs", "bsgg", "btc", "dot", "doge", "enj",
		"erg", "eth", "flow", "mana", "sand", "sol", "wmemo",
	}

	for _, coin := range coins {
		filename := filepath.Join(dir, "coin-price-data-"+coin+"-usd.csv")
		writeTestCSV(t, filename, [][]string{
			{"date", "price"},
			{"2021-10-21 00:00:00 UTC", "123.45"},
		})
	}

	original := coinHistoricalPrices
	t.Cleanup(func() {
		coinHistoricalPrices = original
	})

	if err := loadPriceData(dir + string(os.PathSeparator)); err != nil {
		t.Fatalf("loadPriceData() returned unexpected error: %v", err)
	}

	if got := coinHistoricalPrices["btc@2021-10-21"]; got != 123.45 {
		t.Errorf("BTC price = %f, want 123.45", got)
	}

	if got := coinHistoricalPrices["eth@2021-10-21"]; got != 123.45 {
		t.Errorf("ETH price = %f, want 123.45", got)
	}
}

func TestLookupHistoricalTokenValue(t *testing.T) {
	original := coinHistoricalPrices
	coinHistoricalPrices = map[string]float32{
		"btc@2021-10-21": 123.45,
	}
	t.Cleanup(func() {
		coinHistoricalPrices = original
	})

	tests := []struct {
		name    string
		token   string
		date    string
		want    float32
		wantErr bool
	}{
		{
			name:  "cached price",
			token: "btc",
			date:  "2021-10-21 12:00:00",
			want:  123.45,
		},
		{
			name:  "case insensitive USD",
			token: "USD",
			date:  "invalid date",
			want:  -1,
		},
		{
			name:  "missing price",
			token: "eth",
			date:  "2021-10-21 12:00:00",
			want:  -1,
		},
		{
			name:    "invalid date",
			token:   "btc",
			date:    "not-a-date",
			want:    -1,
			wantErr: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := LookupHistoricalTokenValue(test.token, test.date)

			if (err != nil) != test.wantErr {
				t.Fatalf("error = %v, wantErr %t", err, test.wantErr)
			}

			if got != test.want {
				t.Errorf("price = %f, want %f", got, test.want)
			}
		})
	}
}

