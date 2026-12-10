// Command demo exercises 2PCDL against a live Elasticsearch or ClickHouse
// cluster: recovery on startup, an atomic multi-document transaction, and a
// dwell-locked snapshot read.
//
// Usage:
//
//	./bin/demo -engine es -es http://localhost:19401
//	./bin/demo -engine ch -ch http://localhost:18123 -chcluster pcdl
package main

import (
	"context"
	"flag"
	"fmt"
	"log"

	"github.com/bigbases/2pcdl/store"
	"github.com/bigbases/2pcdl/txn"
)

func main() {
	engine := flag.String("engine", "es", "target engine: es or ch")
	esURL := flag.String("es", "http://localhost:19401", "Elasticsearch base URL")
	chURL := flag.String("ch", "http://localhost:18123", "ClickHouse HTTP base URL")
	chCluster := flag.String("chcluster", "pcdl", "ClickHouse cluster name (empty for single-node)")
	flag.Parse()
	ctx := context.Background()

	var s store.Store
	switch *engine {
	case "es":
		s = store.NewESStore(*esURL)
	case "ch":
		ch := store.NewCHStore(*chURL)
		ch.Cluster = *chCluster
		if *chCluster != "" {
			ch.Settings = map[string]string{
				"insert_quorum":          "2",
				"insert_quorum_parallel": "1",
				"insert_deduplicate":     "0",
			}
		}
		s = ch
	default:
		log.Fatalf("unknown -engine %q (expected es or ch)", *engine)
	}

	m := txn.New(s)

	// 1. Run recovery on startup and mark the manager ready to serve.
	if err := runDemo(ctx, m); err != nil {
		log.Fatal(err)
	}
}

func runDemo(ctx context.Context, m *txn.Manager) error {
	if err := m.Start(ctx); err != nil {
		return fmt.Errorf("recovery: %w", err)
	}

	order := store.DocRef{Index: "demo_orders", ID: "o-1"}
	payment := store.DocRef{Index: "demo_payments", ID: "p-1"}

	// 2. Atomically write an order and its payment in one 4-round transaction.
	err := m.Execute(ctx, txn.Txn{ID: "demo-commit", Ops: []txn.Op{
		{Ref: order, Doc: store.Doc{"item": "keyboard", "amount": 42}},
		{Ref: payment, Doc: store.Doc{"order": "o-1", "amount": 42}},
	}})
	if err != nil {
		return fmt.Errorf("commit txn: %w", err)
	}
	fmt.Println("committed: order o-1 + payment p-1 written atomically")

	// 3. Atomic snapshot read under dwell locks.
	snap, err := m.Read(ctx, "demo-read", []store.DocRef{order, payment})
	if err != nil {
		return fmt.Errorf("read txn: %w", err)
	}
	fmt.Printf("consistent snapshot: order=%v payment=%v\n",
		snap[order.Key()], snap[payment.Key()])

	fmt.Println("demo complete")
	return nil
}
