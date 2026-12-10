package storage

const DelayedSetKey = "tasks:delayed"

func ReadyQueueKey(queue string) string {
	return "queue:ready:" + queue
}
