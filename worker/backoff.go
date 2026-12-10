package worker

import "time"

const maxBackoffShift = 16

// RetryDelay is how long to wait before the next attempt.
// attempt is the value stored after the worker increments it on claim.
// The delay is 2^attempt seconds, capped at 2^16 seconds.
// Values below 1 are treated as 1.
func RetryDelay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	if attempt > maxBackoffShift {
		attempt = maxBackoffShift
	}
	return time.Duration(uint(1)<<uint(attempt)) * time.Second
}
