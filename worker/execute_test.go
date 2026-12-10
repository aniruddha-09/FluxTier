package worker

import "testing"

func TestEvaluate(t *testing.T) {
	if err := Evaluate(nil); err != nil {
		t.Fatalf("nil payload: %v", err)
	}
	if err := Evaluate([]byte("X")); err != nil {
		t.Fatalf("short payload: %v", err)
	}
	if err := Evaluate([]byte(`{"key":"value"}`)); err != nil {
		t.Fatalf("success payload: %v", err)
	}
	if err := Evaluate([]byte(`{"fail_me":true}`)); err == nil {
		t.Fatal("expected fail_me to return an error")
	}
}
