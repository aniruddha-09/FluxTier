package worker

import (
	"bytes"
	"fmt"
	"time"
)

// Evaluate is the demo task handler. A payload containing fail_me fails.
func Evaluate(payload []byte) error {
	if bytes.Contains(payload, []byte("fail_me")) {
		return fmt.Errorf("simulated execution error")
	}
	return nil
}

func execute(payload []byte) error {
	time.Sleep(time.Second)
	return Evaluate(payload)
}
