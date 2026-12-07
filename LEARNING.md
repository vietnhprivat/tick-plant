# Learning log

## Milestone 1: Coinbase L1 + trades → Kafka

### Log

- 2026-12-07: Scaffolded uv workspace (root + `pipeline` package).

### Questions to answer

1. Why do quotes and trades go in separate topics?
2. What's the typical difference between exchange_ts and recv_ts, and what does it tell me?
3. If my consumer is down 10 minutes, does it catch up? Why?
4. How many msgs/sec on quotes vs trades, and why does one dominate?
5. What would happen to mid price calculations if quotes arrived out of order?
6. Why do all BTC messages land in the same partition, and why does that matter?
7. How do I see consumer group lag, and how do I reset a group to earliest?
