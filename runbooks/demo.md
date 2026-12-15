# Portfolio demo

1. Run `make demo-tiny`. Verify 7,600 cents of cash and 100 cents still in transit.
2. Run `make up`, `make seed` and `make run`. Inspect `B-2` and retrieve the payment, processor and bank evidence with the reviewer role.
3. Submit a 100-cent bank row for `L-2` in the fixture environment. Confirm that the residual closes and `B-2` retains the original 2,600 cents and evidence.
4. In a fresh database and Kafka topic, run `make replay-100k verify`. Check 100,000 deliveries, 85,000 unique receipts, the full posting-key set and zero imbalances.
5. Show the independently confirmed original broker offset and empty success marker. Run the post-ack crash demo, confirm a higher offset and lease generation, and verify the single journal/inbox entry and current reporting projection.
6. Use `make drill-restore` to show that an older PostgreSQL dump plus archived evidence reproduces the new financial state.

Use `make verify-bundle` to checksum the manifest, oracle result, crash traces and reporting proof. Keep raw evidence and database dumps outside the public bundle.
