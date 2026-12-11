# Dataset data dictionary

The following column names and basic meanings are derived from the supplied `Dataset1_raw.csv`. Confirm domain-specific definitions against the original source/provider.

| Column | Observed type | Working interpretation |
|---|---|---|
| `SN` | integer | Sequence number of a station stop within a train schedule |
| `Train_No` | integer | Train identifier |
| `Station_Code` | string | Station code |
| `1A` | integer | Source-provided 1A field; meaning should be confirmed |
| `2A` | integer | Source-provided 2A field; meaning should be confirmed |
| `3A` | integer | Source-provided 3A field; meaning should be confirmed |
| `SL` | integer | Source-provided SL field; meaning should be confirmed |
| `Station_Name` | string | Station name |
| `Route_Number` | integer | Route number |
| `Arrival_time` | string | Scheduled arrival time in `HH:mm:ss` format |
| `Departure_Time` | string | Scheduled departure time in `HH:mm:ss` format |
| `Distance` | integer | Cumulative distance value recorded at the stop (confirm source semantics) |
