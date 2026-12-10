package client

import "testing"

func routeSnapshot(revision uint64, term uint64) QueueDescription {
	return QueueDescription{ClusterUID: "c", QueueUID: "q", DefinitionRevision: revision, Partitions: []PartitionRoute{{Index: 0, PartitionUID: "p", OwnerGroupUID: "o", PlacementEpoch: 1, Ready: true, LeaderEndpoint: "127.0.0.1:1", LeaderNodeUID: "node-a", LeaderTerm: term}}}
}

func TestRouteCacheOlderRevisionCannotOverwriteNewer(t *testing.T) {
	c := NewRouteCache()
	if ok, err := c.StoreIfNewer(routeSnapshot(8, 4)); err != nil || !ok {
		t.Fatalf("store newer: ok=%v err=%v", ok, err)
	}
	if ok, err := c.StoreIfNewer(routeSnapshot(7, 99)); err != nil || ok {
		t.Fatalf("older description must lose CAS: ok=%v err=%v", ok, err)
	}
	got, _ := c.Load()
	if got.DefinitionRevision != 8 {
		t.Fatalf("older description replaced current revision: %d", got.DefinitionRevision)
	}
}

func TestRouteCacheComparesLeaderTermOnlyWithinPartition(t *testing.T) {
	c := NewRouteCache()
	q := QueueDescription{ClusterUID: "c", QueueUID: "q", DefinitionRevision: 1, Partitions: []PartitionRoute{
		{Index: 0, PartitionUID: "p0", OwnerGroupUID: "o0", PlacementEpoch: 1, Ready: true, LeaderEndpoint: "a", LeaderNodeUID: "n0", LeaderTerm: 8},
		{Index: 1, PartitionUID: "p1", OwnerGroupUID: "o1", PlacementEpoch: 1, Ready: true, LeaderEndpoint: "b", LeaderNodeUID: "n1", LeaderTerm: 2},
	}}
	if _, err := c.StoreIfNewer(q); err != nil {
		t.Fatal(err)
	}
	q.Partitions[1].LeaderEndpoint = "c"
	q.Partitions[1].LeaderTerm = 3
	if _, err := c.StoreIfNewer(q); err != nil {
		t.Fatalf("independent partition term must be accepted: %v", err)
	}
}
