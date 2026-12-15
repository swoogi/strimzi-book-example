# Chapter 10. Verifying a refreshed proposal

In section 10.2.2, `bash wait-kafka.sh` checks the Cruise Control Pod image
(`quay.io/strimzi/kafka:1.4.0-kafka-4.4.0`) and the server JAR (`cruise-control-3.1.0.jar`).
If either differs, check the Operator image settings before loading data. The lab uses manual
approval and leaves the Early Access `imbalance` mode disabled.

Run the refresh commands in section 10.3.3 from `examples/ch10-capacity-rebalancing`. Keep the same terminal so that `proposal_evidence` points to the same directory throughout the refresh.

| File in the evidence directory | What to check |
|---|---|
| `before-rebalance.json`, `before-configmap.json`, `old-session.txt` | The original proposal, broker load and session ID saved before removing the owned ConfigMap. |
| `after-rebalance.json`, `after-configmap.json` | The refreshed proposal and replacement load table. The KafkaRebalance UID must match the original, the ConfigMap UID must change, and its owner must still be the same KafkaRebalance. |
| `session-link.json` | Written after verification succeeds. It records the two session IDs, the new ConfigMap UID, proposed movement and broker 3's before-and-after load. |

If the prepare step fails, stop before requesting the refresh. If waiting or verification fails, keep the evidence directory and leave the proposal unapproved. Check the current generation, the `ProposalReady` condition and the session ID. A cleared annotation alone does not establish that the proposal is fresh. Compare the saved broker load with the refreshed table. The proposal must show increases in both replica count and disk usage on broker 3. Run `bash inspect.sh replicas` to check actual placement. Until approval, the replicas for `orders` should still be on brokers 0 and 1.

[Full lab procedure in Korean](README.md)
