package main

import (
	"strings"
	"testing"
)

func TestConvertUtcToUKTime(t *testing.T) {
	tests := []struct {
		name, input, want string
		wantErr           bool
	}{
		{"winter GMT", "2024-01-15 12:34:56", "2024-01-15 12:34:56", false},
		{"summer BST", "2024-07-15 12:34:56", "2024-07-15 13:34:56", false},
		{"invalid timestamp", "not-a-timestamp", "", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := convertUtcToUKTime(tt.input)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected an error")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestAreRowValuesAcceptable(t *testing.T) {
	tests := []struct {
		name, currency, expectedCurrency, nativeCurrency, expectedNativeCurrency string
		kind, expectedKind, expectedToCurrency, expectedToAmount                 string
		row                                                                      []string
		want                                                                     bool
	}{
		{
			name: "all values match", currency: "GBP", expectedCurrency: "GBP",
			nativeCurrency: "GBP", expectedNativeCurrency: "GBP",
			kind: "viban_purchase", expectedKind: "viban_purchase",
			expectedToCurrency: "BTC", expectedToAmount: "0.01",
			row: testCDCRawRow("GBP", "BTC", "0.01"), want: true,
		},
		{
			name: "destination currency mismatch", currency: "GBP", expectedCurrency: "GBP",
			nativeCurrency: "GBP", expectedNativeCurrency: "GBP",
			kind: "viban_purchase", expectedKind: "viban_purchase",
			expectedToCurrency: "BTC", expectedToAmount: "0.01",
			row: testCDCRawRow("GBP", "ETH", "0.01"), want: false,
		},
		{
			name: "destination amount mismatch", currency: "GBP", expectedCurrency: "GBP",
			nativeCurrency: "GBP", expectedNativeCurrency: "GBP",
			kind: "viban_purchase", expectedKind: "viban_purchase",
			expectedToCurrency: "BTC", expectedToAmount: "0.01",
			row: testCDCRawRow("GBP", "BTC", "0.02"), want: false,
		},
		{
			name: "blank destination fields", currency: "CRO", expectedCurrency: "CRO",
			nativeCurrency: "USD", expectedNativeCurrency: "USD",
			kind: "referral_gift", expectedKind: "referral_gift",
			row: testCDCRawRow("", "", ""), want: true,
		},
		{
			name: "currency mismatch", currency: "BTC", expectedCurrency: "CRO",
			nativeCurrency: "USD", expectedNativeCurrency: "USD",
			kind: "referral_gift", expectedKind: "referral_gift",
			row: testCDCRawRow("", "", ""), want: false,
		},
		{
			name: "native currency mismatch", currency: "CRO", expectedCurrency: "CRO",
			nativeCurrency: "GBP", expectedNativeCurrency: "USD",
			kind: "referral_gift", expectedKind: "referral_gift",
			row: testCDCRawRow("", "", ""), want: false,
		},
		{
			name: "transaction kind mismatch", currency: "CRO", expectedCurrency: "CRO",
			nativeCurrency: "USD", expectedNativeCurrency: "USD",
			kind: "crypto_deposit", expectedKind: "referral_gift",
			row: testCDCRawRow("", "", ""), want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := areRowValuesAcceptable(
				2, tt.row, tt.currency, tt.expectedCurrency,
				tt.nativeCurrency, tt.expectedNativeCurrency,
				tt.kind, tt.expectedKind, tt.expectedToCurrency, tt.expectedToAmount,
			)
			if got != tt.want {
				t.Errorf("got %t, want %t", got, tt.want)
			}
		})
	}
}

func TestConvertTransactionsRejectsInvalidInput(t *testing.T) {
	validHeader := testCDCHeader()

	tests := []struct {
		name       string
		input      [][]string
		wantErrors []string
	}{
		{
			name:       "empty input",
			input:      nil,
			wantErrors: []string{"input CSV contains no rows"},
		},
		{
			name: "unexpected header",
			input: [][]string{
				{"Timestamp", "Description"},
			},
			wantErrors: []string{"first row does not match the expected CSV header"},
		},
		{
			name: "row has too few columns",
			input: [][]string{
				validHeader,
				testCDCRawRow("GBP", "BTC", "0.01")[:10],
			},
			wantErrors: []string{"in row 2", "expected 11 columns", "found 10"},
		},
		{
			name: "row has too many columns",
			input: [][]string{
				validHeader,
				append(testCDCRawRow("GBP", "BTC", "0.01"), "unexpected column"),
			},
			wantErrors: []string{"in row 2", "expected 11 columns", "found 12"},
		},
		{
			name: "invalid timestamp",
			input: [][]string{
				validHeader,
				testCDCRawRowWithTimestamp(
					"not-a-timestamp", "test transaction", "GBP", "1",
					"", "", "GBP", "1", "test_kind",
				),
			},
			wantErrors: []string{"in row 2", "invalid UTC timestamp", "not-a-timestamp"},
		},
		{
			name: "malformed exchange description",
			input: [][]string{
				validHeader,
				testCDCRawRowWithTimestamp(
					"2024-01-15 12:00:00", " -> ", "BTC", "-0.1",
					"ETH", "1.5", "GBP", "-200", "crypto_exchange",
				),
			},
			wantErrors: []string{"in row 2", "malformed exchange description", " -> "},
		},
		{
			name: "malformed withdrawal description",
			input: [][]string{
				validHeader,
				testCDCRawRowWithTimestamp(
					"2024-01-15 12:00:00", "Withdraw ", "BTC", "-0.1",
					"", "", "GBP", "-200", "crypto_withdrawal",
				),
			},
			wantErrors: []string{"in row 2", "malformed withdrawal description", "Withdraw "},
		},
		{
			name: "malformed deposit description",
			input: [][]string{
				validHeader,
				testCDCRawRowWithTimestamp(
					"2024-01-15 12:00:00", " Deposit", "ETH", "1",
					"", "", "GBP", "1", "crypto_deposit",
				),
			},
			wantErrors: []string{"in row 2", "malformed deposit description", " Deposit"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			output, err := convertTransactions(tt.input)
			if err == nil {
				t.Fatalf("convertTransactions() error = nil, want an error")
			}
			if output != nil {
				t.Errorf("convertTransactions() output = %#v, want nil on error", output)
			}
			for _, want := range tt.wantErrors {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not contain %q", err, want)
				}
			}
		})
	}
}

func TestConvertTransactionsExchangeEntries(t *testing.T) {
	transactions := [][]string{
		testCDCHeader(),
		testCDCRawRowWithTimestamp("2024-01-03 12:00:00", "BTC -> ETH", "BTC", "-0.1", "ETH", "1.5", "GBP", "-200", "crypto_exchange"),
		testCDCRawRowWithTimestamp("2024-01-02 12:00:00", "GBP -> BTC", "GBP", "-100", "BTC", "0.02", "GBP", "-100", "viban_purchase"),
		testCDCRawRowWithTimestamp("2024-01-01 12:00:00", "GBP -> BTC", "GBP", "-50", "BTC", "0.01", "GBP", "-50", "viban_purchase"),
	}

	entries := testCDCEntriesByCurrency(t, transactions)
	btc := entries["BTC"]
	if len(btc) != 3 {
		t.Fatalf("got %d BTC entries, want 3", len(btc))
	}
	want := []struct{ date, kind string }{
		{"2024-01-01 12:00:00", "BUY"},
		{"2024-01-02 12:00:00", "BUY"},
		{"2024-01-03 12:00:00", "SELL"},
	}
	for i, expected := range want {
		if btc[i][2] != expected.date {
			t.Errorf("BTC entry %d date = %q, want %q", i, btc[i][2], expected.date)
		}
		if btc[i][13] != expected.kind {
			t.Errorf("BTC entry %d type = %q, want %q", i, btc[i][13], expected.kind)
		}
	}

	eth := entries["ETH"]
	if len(eth) != 1 {
		t.Fatalf("got %d ETH entries, want 1", len(eth))
	}
	if eth[0][13] != "BUY" || eth[0][4] != "1.5" {
		t.Errorf("unexpected ETH entry: type=%q amount=%q", eth[0][13], eth[0][4])
	}
}

func TestConvertTransactionsBadCryptoExchangeUsesDestinationCurrency(t *testing.T) {
	transactions := [][]string{
		testCDCHeader(),
		testCDCRawRowWithTimestamp("2024-01-03 12:00:00", "BTC -> ETH", "BTC", "0.1", "ETH", "1.5", "GBP", "200", "crypto_exchange"),
	}

	entries := testCDCEntriesByCurrency(t, transactions)
	if len(entries["BTC"]) != 0 {
		t.Errorf("got %d BTC entries, want none", len(entries["BTC"]))
	}
	eth := entries["ETH"]
	if len(eth) != 1 {
		t.Fatalf("got %d ETH entries, want 1", len(eth))
	}
	if eth[0][13] != "BUY **BAD DATA**" {
		t.Errorf("got entry type %q, want BUY **BAD DATA**", eth[0][13])
	}
}

func testCDCHeader() []string {
	return []string{
		"Timestamp (UTC)", "Transaction Description", "Currency", "Amount",
		"To Currency", "To Amount", "Native Currency", "Native Amount",
		"Native Amount (in USD)", "Transaction Kind", "Transaction Hash",
	}
}

func testCDCRawRow(currency, toCurrency, toAmount string) []string {
	return testCDCRawRowWithTimestamp(
		"2024-01-15 12:00:00", "test transaction", currency, "1",
		toCurrency, toAmount, "USD", "1", "test_kind",
	)
}

func testCDCRawRowWithTimestamp(timestamp, description, currency, amount, toCurrency, toAmount, nativeCurrency, nativeAmount, kind string) []string {
	return []string{timestamp, description, currency, amount, toCurrency, toAmount, nativeCurrency, nativeAmount, "", kind, "test-hash"}
}

func testCDCEntriesByCurrency(t testing.TB, transactions [][]string) map[string][][]string {
	t.Helper()
	data, err := convertTransactions(transactions)
	if err != nil {
		t.Fatalf("convertTransactions() returned an unexpected error: %v", err)
	}

	entries := make(map[string][][]string)
	currentCurrency := ""
	for _, row := range data {
		if len(row) == 2 && row[1] == "Data for a fixed currency" {
			currentCurrency = row[0]
			continue
		}
		if currentCurrency != "" && len(row) > 13 {
			entries[currentCurrency] = append(entries[currentCurrency], row)
		}
	}
	return entries
}
