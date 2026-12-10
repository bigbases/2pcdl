package main

import (
	"context"
	"testing"

	"github.com/bigbases/2pcdl/store"
	"github.com/bigbases/2pcdl/txn"
)

func TestRunDemo(t *testing.T) {
	ms := store.NewMemStore()
	m := txn.New(ms)
	if err := runDemo(context.Background(), m); err != nil {
		t.Fatalf("runDemo failed: %v", err)
	}
}
