# Data Processing

A collection of utilities for processing crypto exchange transaction data, historical cryptocurrency prices and currency exchange rates.

## Utilities

### Cryptocurrency transactions

The following utilities convert transaction data exported from cryptocurrency platforms into a common, exchange-independent CSV format.

- **`cdc/`** – Processes transaction data exported from Crypto.com.
- **`kraken/`** – Processes ledger data exported from Kraken. Also includes functionality for retrieving historical cryptocurrency prices from CoinGecko.
- **`nexo/`** – Processes transaction data exported from Nexo.

The converters interpret platform-specific transaction types and fields, validate input data and produce records in a common format.

Export formats are subject to change as platforms update their services. The converters target particular input formats and are not intended to provide backward compatibility with historical export formats.

### Cryptocurrency prices

- **`price-plots/`** – Retrieves historical cryptocurrency prices from CoinGecko and generates plots showing the prices of two cryptocurrencies and their relative value.

### Currency exchange rates

- **`xe-date/`** – Retrieves historical USD to GBP exchange rates from XE and writes the results in CSV format.

## Technologies

The utilities are primarily written in Go, with additional Python and shell scripts.

## Licence

This project is licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) for details.
