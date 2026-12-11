// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package atepg

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/protobuf/proto"
)

const (
	benchAtespace = "bench"
	// benchActors is how many Actors a benchmark loads before it measures.
	// Updates rotate through them, so they spread over the table's pages.
	benchActors = 1024
	// benchLoaders is how many goroutines load or churn Actors during setup.
	benchLoaders = 8
)

// benchSpecPadding is the number of bytes added to the part of an Actor that
// clients write. The store does no API validation, so the padding goes in a
// worker_selector label value longer than the API allows. PostgreSQL moves a
// bytea out of line once its row passes about 2 kB, so the sizes cross that.
var benchSpecPadding = []int{0, 1 << 10, 2 << 10, 4 << 10}

func BenchmarkActor(b *testing.B) {
	// Every store setup logs its migration check, which would land in the
	// middle of the result lines.
	logger := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	b.Cleanup(func() { slog.SetDefault(logger) })

	for _, pad := range benchSpecPadding {
		b.Run(fmt.Sprintf("pad=%d", pad), func(b *testing.B) {
			b.Run("UpdateStatus", func(b *testing.B) { benchUpdateActor(b, pad, benchMutateStatus) })
			b.Run("UpdateStatusParallel", func(b *testing.B) { benchUpdateActorParallel(b, pad, benchMutateStatus) })
			b.Run("UpdateSpec", func(b *testing.B) { benchUpdateActor(b, pad, benchMutateSpec) })
			b.Run("Get", func(b *testing.B) { benchGetActor(b, pad) })
			b.Run("List", func(b *testing.B) { benchListActors(b, pad) })
			b.Run("Create", func(b *testing.B) { benchCreateActor(b, pad) })
			b.Run("Footprint", func(b *testing.B) { benchActorFootprint(b, pad) })
		})
	}
}

// benchMutateStatus changes status and nothing else, keeping its size.
func benchMutateStatus(a *ateapi.Actor) {
	if a.Status.State == ateapi.ActorState_ACTOR_STATE_RUNNING {
		a.Status.State = ateapi.ActorState_ACTOR_STATE_SUSPENDED
	} else {
		a.Status.State = ateapi.ActorState_ACTOR_STATE_RUNNING
	}
	a.Status.WorkerAssignment.WorkerEpoch++
}

// benchMutateSpec changes a client-written field and nothing else, keeping
// its size.
func benchMutateSpec(a *ateapi.Actor) {
	if a.WorkerSelector.MatchLabels["tier"] == "free" {
		a.WorkerSelector.MatchLabels["tier"] = "paid"
	} else {
		a.WorkerSelector.MatchLabels["tier"] = "free"
	}
}

func benchUpdateActor(b *testing.B, pad int, mutate func(*ateapi.Actor)) {
	s, actors := setupBenchActors(b, pad, benchActors)
	ctx := b.Context()
	start := walPosition(b, s.pool)
	i := 0
	for b.Loop() {
		idx := i % len(actors)
		updated, err := benchUpdate(ctx, s, actors[idx], mutate)
		if err != nil {
			b.Fatalf("UpdateActor failed: %v", err)
		}
		actors[idx] = updated
		i++
	}
	reportWAL(b, s.pool, start)
}

func benchUpdateActorParallel(b *testing.B, pad int, mutate func(*ateapi.Actor)) {
	s, actors := setupBenchActors(b, pad, benchActors)
	ctx := b.Context()
	// Each goroutine updates its own Actors, so no update loses a version
	// race.
	workers := runtime.GOMAXPROCS(0)
	owned := make([][]int, workers)
	for i := range actors {
		owned[i%workers] = append(owned[i%workers], i)
	}
	var next atomic.Int64
	start := walPosition(b, s.pool)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		mine := owned[int(next.Add(1)-1)%workers]
		if len(mine) == 0 {
			b.Errorf("%d Actors are too few for %d goroutines", len(actors), workers)
			return
		}
		for j := 0; pb.Next(); j++ {
			idx := mine[j%len(mine)]
			updated, err := benchUpdate(ctx, s, actors[idx], mutate)
			if err != nil {
				b.Errorf("UpdateActor failed: %v", err)
				return
			}
			actors[idx] = updated
		}
	})
	b.StopTimer()
	reportWAL(b, s.pool, start)
}

func benchUpdate(ctx context.Context, s *Persistence, actor *ateapi.Actor, mutate func(*ateapi.Actor)) (*ateapi.Actor, error) {
	return s.UpdateActor(ctx, resources.ActorRefFromActor(actor), store.PreconditionFrom(actor), func(toUpdate *ateapi.Actor) error {
		mutate(toUpdate)
		return nil
	})
}

func benchGetActor(b *testing.B, pad int) {
	s, actors := setupBenchActors(b, pad, benchActors)
	ctx := b.Context()
	i := 0
	for b.Loop() {
		if _, err := s.GetActor(ctx, resources.ActorRefFromActor(actors[i%len(actors)])); err != nil {
			b.Fatalf("GetActor failed: %v", err)
		}
		i++
	}
}

func benchListActors(b *testing.B, pad int) {
	s, _ := setupBenchActors(b, pad, benchActors)
	ctx := b.Context()
	const pageSize = 100
	for b.Loop() {
		page, err := s.ListActors(ctx, benchAtespace, store.ListOptions{PageSize: pageSize})
		if err != nil {
			b.Fatalf("ListActors failed: %v", err)
		}
		if len(page.Items) != pageSize {
			b.Fatalf("ListActors returned %d Actors, want %d", len(page.Items), pageSize)
		}
	}
}

func benchCreateActor(b *testing.B, pad int) {
	s, _ := setupBenchActors(b, pad, 0)
	ctx := b.Context()
	padding := benchPadding(pad)
	start := walPosition(b, s.pool)
	i := 0
	for b.Loop() {
		if _, err := s.CreateActor(ctx, newBenchActor(fmt.Sprintf("created-%d", i), padding)); err != nil {
			b.Fatalf("CreateActor failed: %v", err)
		}
		i++
	}
	reportWAL(b, s.pool, start)
}

// benchActorFootprint reports the disk space an Actor takes, tables, indexes
// and TOAST included, once loaded and again after its status has changed
// several times. Its ns/op is the time of one whole load and is not a result.
func benchActorFootprint(b *testing.B, pad int) {
	const statusUpdates = 5
	var loaded, churned int64
	for b.Loop() {
		s, actors := setupBenchActors(b, pad, benchActors)
		loaded = actorRelationBytes(b, s.pool)
		for range statusUpdates {
			benchForEach(b, len(actors), func(i int) error {
				updated, err := benchUpdate(b.Context(), s, actors[i], benchMutateStatus)
				actors[i] = updated
				return err
			})
		}
		churned = actorRelationBytes(b, s.pool)
	}
	sample := newBenchActor("sample", benchPadding(pad))
	b.ReportMetric(float64(proto.Size(sample.GetStatus())), "status-B")
	sample.Status = nil
	b.ReportMetric(float64(proto.Size(sample)), "spec-B")
	b.ReportMetric(float64(loaded)/benchActors, "disk-B/actor")
	b.ReportMetric(float64(churned)/benchActors, "churned-disk-B/actor")
}

// setupBenchActors returns an empty store holding n Actors whose spec carries
// pad bytes of padding, and the Actors as stored.
func setupBenchActors(b *testing.B, pad, n int) (*Persistence, []*ateapi.Actor) {
	b.Helper()
	s := setupPostgresPersistence(b)
	createTestAtespace(b, s, benchAtespace)
	padding := benchPadding(pad)
	actors := make([]*ateapi.Actor, n)
	benchForEach(b, n, func(i int) error {
		created, err := s.CreateActor(b.Context(), newBenchActor(fmt.Sprintf("actor-%05d", i), padding))
		actors[i] = created
		return err
	})
	return s, actors
}

// benchForEach calls fn for every index below n from benchLoaders goroutines.
func benchForEach(b *testing.B, n int, fn func(i int) error) {
	b.Helper()
	var wg sync.WaitGroup
	var next atomic.Int64
	errs := make([]error, benchLoaders)
	for w := range benchLoaders {
		wg.Go(func() {
			for {
				i := int(next.Add(1) - 1)
				if i >= n {
					return
				}
				if err := fn(i); err != nil {
					errs[w] = err
					return
				}
			}
		})
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			b.Fatalf("benchmark setup failed: %v", err)
		}
	}
}

// benchPadding returns n bytes of text PostgreSQL cannot compress, so a
// padded row is as large on disk as it is on the wire.
func benchPadding(n int) string {
	const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	r := rand.New(rand.NewPCG(1, uint64(n)))
	var sb strings.Builder
	sb.Grow(n)
	for range n {
		sb.WriteByte(alphabet[r.IntN(len(alphabet))])
	}
	return sb.String()
}

// newBenchActor builds an Actor with the status of one that has run and
// taken a snapshot.
func newBenchActor(name, padding string) *ateapi.Actor {
	const (
		node        = "gke-substrate-default-pool-1a2b3c4d-e5f6"
		templateUID = "5b0f3c1e-8a47-4d2b-9e6f-0c1d2e3f4a5b"
		snapshot    = "c2a4e6f8-1b3d-4f5a-8c7e-9d0b1a2c3e4f"
	)
	selector := map[string]string{"tier": "free"}
	if padding != "" {
		selector["padding"] = padding
	}
	return &ateapi.Actor{
		Metadata:       &ateapi.ResourceMetadata{Atespace: benchAtespace, Name: name},
		ActorTemplate:  &ateapi.ObjectRef{Atespace: benchAtespace, Name: "glutton"},
		WorkerSelector: &ateapi.Selector{MatchLabels: selector},
		Status: &ateapi.ActorStatus{
			State: ateapi.ActorState_ACTOR_STATE_RUNNING,
			WorkerAssignment: &ateapi.WorkerAssignment{
				Worker:          &ateapi.ObjectRef{Name: "3f9a5c2e-1d47-4b8a-9f21-6c0e5a7d3b18"},
				WorkerNamespace: "benchmark-workloads",
				WorkerPool:      "benchmark-worker",
				WorkerPod:       "benchmark-worker-7d9c5b6f4-x2k8q",
				WorkerPodUid:    "d41b6e97-5a02-4c8d-b3f7-90e2c1a86d54",
				WorkerPodIps:    []string{"10.52.3.17"},
				NodeName:        node,
				WorkerEpoch:     1,
				WorkerSpiffeId:  "spiffe://cluster.local/ns/benchmark-workloads/sa/benchmark-worker",
			},
			AssignedNode: node,
			Snapshots: []*ateapi.Snapshot{{
				Uuid:             snapshot,
				Generation:       1,
				Owner:            ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR,
				Fidelity:         ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
				ActorTemplateUid: templateUID,
				Locality:         node,
				DurableSnapshot: &ateapi.SnapshotStorage{
					State: ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED,
					Object: &ateapi.ObjectSnapshot{
						SnapshotUri: "gs://substrate-snapshots/prod/atespaces/" + benchAtespace + "/actors/6b1f9d0c-4a2e-4d38-9c77-5e0a1b2c3d4e/snapshots/" + snapshot,
					},
				},
			}},
			LastAssignedGeneration: 1,
		},
	}
}

// walPosition returns where the next WAL record will be written.
func walPosition(b *testing.B, pool *pgxpool.Pool) string {
	b.Helper()
	ctx := context.Background()
	// pg_walinspect ships with PostgreSQL and attributes WAL to record types,
	// which the cumulative statistics views only do after a delay.
	if _, err := pool.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS pg_walinspect`); err != nil {
		b.Fatalf("creating pg_walinspect: %v", err)
	}
	var lsn string
	if err := pool.QueryRow(ctx, `SELECT pg_current_wal_insert_lsn()::text`).Scan(&lsn); err != nil {
		b.Fatalf("reading the WAL position: %v", err)
	}
	return lsn
}

// reportWAL reports the WAL written since start, per operation. Full-page
// images are reported apart from the records, because how many there are
// depends on when the last checkpoint ran. It also reports how many heap
// updates there were and how many of them were HOT, which need no index
// write.
func reportWAL(b *testing.B, pool *pgxpool.Pool, start string) {
	b.Helper()
	// Every operation committed, so its WAL is flushed.
	rows, err := pool.Query(context.Background(), `
		SELECT "resource_manager/record_type", count::bigint, record_size::bigint, fpi_size::bigint
		FROM pg_get_wal_stats($1::pg_lsn, pg_current_wal_flush_lsn(), true)`, start)
	if err != nil {
		b.Fatalf("reading WAL statistics: %v", err)
	}
	var recordBytes, fpiBytes, updates, hotUpdates int64
	var recordType string
	var count, recordSize, fpiSize int64
	_, err = pgx.ForEachRow(rows, []any{&recordType, &count, &recordSize, &fpiSize}, func() error {
		recordBytes += recordSize
		fpiBytes += fpiSize
		switch {
		case strings.HasPrefix(recordType, "Heap/HOT_UPDATE"):
			hotUpdates += count
			updates += count
		case strings.HasPrefix(recordType, "Heap/UPDATE"):
			updates += count
		}
		return nil
	})
	if err != nil {
		b.Fatalf("reading WAL statistics: %v", err)
	}
	n := float64(b.N)
	b.ReportMetric(float64(recordBytes)/n, "wal-B/op")
	b.ReportMetric(float64(fpiBytes)/n, "wal-fpi-B/op")
	b.ReportMetric(float64(updates)/n, "heap-updates/op")
	b.ReportMetric(float64(hotUpdates)/n, "hot-updates/op")
}

// actorRelationBytes returns the disk space of the tables that hold Actors,
// with their indexes and TOAST tables.
func actorRelationBytes(b *testing.B, pool *pgxpool.Pool) int64 {
	b.Helper()
	var size int64
	err := pool.QueryRow(context.Background(), `
		SELECT coalesce(sum(pg_total_relation_size(c.oid)), 0)::bigint
		FROM pg_class c
		WHERE c.relnamespace = current_schema()::regnamespace
		  AND c.relkind = 'r'
		  AND c.relname = ANY($1)`, []string{"actors", "actor_statuses"}).Scan(&size)
	if err != nil {
		b.Fatalf("reading relation sizes: %v", err)
	}
	return size
}
