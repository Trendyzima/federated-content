package store

import (
	"context"
	"testing"
)

func TestListDeadLettersRejectsInvalidBoundsBeforeDatabaseAccess(t *testing.T) {
	state := &Store{}
	if _, err := state.ListDeadLetters(context.Background(), "delivery", 0); err == nil {
		t.Fatal("expected zero limit to be rejected")
	}
	if _, err := state.ListDeadLetters(context.Background(), "delivery", 101); err == nil {
		t.Fatal("expected oversized limit to be rejected")
	}
	if _, err := state.ListDeadLetters(context.Background(), "unknown", 25); err == nil {
		t.Fatal("expected unsupported dead-letter kind to be rejected")
	}
}
