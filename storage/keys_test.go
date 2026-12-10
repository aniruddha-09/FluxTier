package storage

import "testing"

func TestReadyQueueKey(t *testing.T) {
	if got := ReadyQueueKey("default"); got != "queue:ready:default" {
		t.Fatalf("ReadyQueueKey(default) = %q", got)
	}
}
