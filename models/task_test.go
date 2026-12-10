package models

import "testing"

func TestLeaseExhausted(t *testing.T) {
	cases := []struct {
		name        string
		attempts    int
		maxAttempts int
		want        bool
	}{
		{name: "attempts remain", attempts: 2, maxAttempts: 3, want: false},
		{name: "attempts equal max", attempts: 3, maxAttempts: 3, want: true},
		{name: "attempts above max", attempts: 4, maxAttempts: 3, want: true},
		{name: "first claim of one", attempts: 1, maxAttempts: 1, want: true},
		{name: "zero max is uncapped", attempts: 100, maxAttempts: 0, want: false},
		{name: "negative max is uncapped", attempts: 1, maxAttempts: -1, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := LeaseExhausted(tc.attempts, tc.maxAttempts); got != tc.want {
				t.Fatalf("LeaseExhausted(%d, %d) = %v, want %v", tc.attempts, tc.maxAttempts, got, tc.want)
			}
		})
	}
}
