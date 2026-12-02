function list_count(value, entries) {
  if (value == "") return 0
  return split(value, entries, ",")
}

/Partition:/ {
  topic = ""
  replicas = ""
  isr = ""
  adding = ""
  removing = ""
  field_count = split($0, fields, "\t")
  for (field_index = 1; field_index <= field_count; field_index++) {
    field = fields[field_index]
    sub(/^[[:space:]]+/, "", field)
    if (field ~ /^Topic: /) {
      topic = field
      sub(/^Topic: /, "", topic)
    } else if (field ~ /^Replicas: /) {
      replicas = field
      sub(/^Replicas: /, "", replicas)
    } else if (field ~ /^Isr: /) {
      isr = field
      sub(/^Isr: /, "", isr)
    } else if (field ~ /^Adding Replicas: /) {
      adding = field
      sub(/^Adding Replicas: /, "", adding)
    } else if (field ~ /^Removing Replicas: /) {
      removing = field
      sub(/^Removing Replicas: /, "", removing)
    }
  }
  if (topic == "" || replicas == "" || isr == "") parse_errors++
  topics[topic] = 1
  partitions++

  replica_count = list_count(replicas)
  isr_count = list_count(isr)
  if (replica_count != isr_count) under_replicated++
  if (adding != "" || removing != "") reassigning++

  replica_match = (("," replicas ",") ~ ("," broker ","))
  isr_match = (("," isr ",") ~ ("," broker ","))
  if (replica_match) {
    replica_partitions++
    replica_by_topic[topic]++
  }
  if (isr_match) {
    isr_partitions++
    isr_by_topic[topic]++
  }
}

END {
  for (topic in topics) topic_count++
  if (partitions == 0) {
    print "ERROR no topic partitions were returned." > "/dev/stderr"
    exit 2
  }
  for (topic in topics) {
    printf "topic=%s replica_partitions=%d isr_partitions=%d\n",
      topic, replica_by_topic[topic] + 0, isr_by_topic[topic] + 0
  }
  if (replica_partitions || isr_partitions || under_replicated || reassigning || parse_errors) {
    printf "BLOCKED broker=%s topics=%d partitions=%d replica_partitions=%d isr_partitions=%d under_replicated=%d reassigning=%d parse_errors=%d\n",
      broker, topic_count, partitions, replica_partitions + 0, isr_partitions + 0,
      under_replicated + 0, reassigning + 0, parse_errors + 0
    exit 1
  }
  printf "PASS broker=%s topics=%d partitions=%d replica_partitions=0 isr_partitions=0 under_replicated=0 reassigning=0 parse_errors=0\n",
    broker, topic_count, partitions
}
