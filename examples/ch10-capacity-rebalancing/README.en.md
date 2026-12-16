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

## If approval stalls

In a terminal with the chapter's kubeconfig, compare the type, reason, and message in
`status.conditions` with the Cruise Control logs for the same time.

```bash
kubectl -n kafka get kafkarebalance add-broker-3 -o yaml
kubectl -n kafka logs deploy/commerce-kafka-cruise-control --since=15m
```

- For `NotReady`, look for HTTP 500 on the `/add_broker` execution request together with
  `There are already 5 active user tasks`. This combination identifies the active task limit.
  Stop waiting for `Ready` and do not repeat `approve`. Save the logs and `results/` and check
  for replica movement and probe sends. In the WSL2 test, neither had started. We cleaned up
  and repeated the lab on a new cluster. We looked up the ID from `Ready to approve session`
  in the `UserTaskManager` logs. After seeing `removed from active tasks list` for that ID,
  we confirmed that the current generation was `ProposalReady` and `status.sessionId` still
  matched before approving. A fixed delay cannot confirm task completion.
- For a return to `PendingProposal`, check the model's valid windows and partitions. Save the
  logs and `results/`. Retry on the same cluster only if the observer stopped before sending
  any of the 30 records, the six `orders` end offsets still total 20,000, and the run's
  `producer.jsonl` exists and is empty. If any check is uncertain, do not resend. Otherwise,
  recreate the dedicated client Pod and use a fresh run ID to check the baseline again.
  Require a valid model window, 100% coverage, and positive movement for the new session.

[Full lab procedure in Korean](README.md)
