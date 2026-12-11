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

// Package resumepaused drives ate-api-server's cold resume path: every
// ResumeActor targets a suspended actor, so ateapi takes the actor lease,
// binds a worker, and waits on an atelet restore. Each resume is followed by a
// suspend that makes the actor cold again. Run on the fake data plane
// (benchmarking/workloads/deploy.sh --fake-data-plane), it measures what a
// cold resume costs ateapi and Postgres without the router or the restore in
// the way. The suspends run at the resume rate, so a capacity it finds is one
// of resume and suspend cycles, not of resumes alone. It sends the actors
// themselves no requests, since none exist there.
package resumepaused

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"maps"
	"math/rand/v2"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/ateinterceptors"
	"go.ate.dev/substrate/internal/benchmarking/boomer/boomerutil"
	"go.ate.dev/substrate/internal/benchmarking/boomer/dynconfig"
	bmetrics "go.ate.dev/substrate/internal/benchmarking/boomer/metrics"
	"go.ate.dev/substrate/internal/benchmarking/boomer/userclass"
	"go.opentelemetry.io/otel"
	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const userClass = "ResumePausedUser"

func init() {
	userclass.Add(userclass.Entry{
		Name:       "resumepaused",
		LocustFile: "resumepaused.py",
		UserClass:  userClass,
		Config:     knobsCodec,
		Init:       initResumePaused,
	})
}

// knobs is the ResumePausedUser slice of the runtime config. The master
// populates target_rps and burst_size from the --target-rps and --burst-size
// locust flags (common/rate_config.py), and a ladder step's @rps suffix
// updates target_rps.
const (
	actorSpecModeSharedTemplate   = "shared_template"
	actorSpecModePerActorTemplate = "per_actor_template"
	actorSpecModeSelfContained    = "self_contained"
)

type knobs struct {
	// TargetRPS is the cold resumes per second this worker paces to; zero
	// means unpaced.
	TargetRPS float64 `json:"target_rps"`
	// BurstSize, when positive, releases cold resumes in waves of up to
	// this many users every BurstSize/TargetRPS seconds instead of spacing
	// them one by one. Zero paces smoothly.
	BurstSize int `json:"burst_size"`
	// ActorSpecMode selects how actors carry their spec:
	// "" or "shared_template" (default), "per_actor_template", or "self_contained".
	ActorSpecMode string `json:"actor_spec_mode"`
	// ActorSpecBytes pads the ActorSpec / ActorTemplate with realistic
	// high-entropy env vars up to this serialized byte size when > 0.
	ActorSpecBytes int `json:"actor_spec_bytes"`
	// DormantActorPct is the percentage (0-100) of cycles that wake a random
	// pre-seeded dormant actor instead of the user's own actor. Requires
	// DormantActorPrefix and DormantActorCount.
	DormantActorPct int `json:"dormant_actor_pct"`
	// DormantActorPrefix and DormantActorCount name the pre-seeded dormant actor
	// pool (<prefix><09d index>) sampled when DormantActorPct > 0.
	DormantActorPrefix string `json:"dormant_actor_prefix"`
	DormantActorCount  int    `json:"dormant_actor_count"`
}

var knobsCodec = dynconfig.Typed[knobs]{
	Validate: func(k knobs) error {
		if k.TargetRPS < 0 {
			return fmt.Errorf("target_rps cannot be negative: %v", k.TargetRPS)
		}
		if k.BurstSize < 0 {
			return fmt.Errorf("burst_size cannot be negative: %d", k.BurstSize)
		}
		if k.BurstSize > 0 && k.TargetRPS <= 0 {
			return fmt.Errorf("burst_size (%d) requires target_rps > 0", k.BurstSize)
		}
		switch k.ActorSpecMode {
		case "", actorSpecModeSharedTemplate, actorSpecModePerActorTemplate, actorSpecModeSelfContained:
		default:
			return fmt.Errorf("invalid actor_spec_mode %q", k.ActorSpecMode)
		}
		if k.ActorSpecBytes < 0 {
			return fmt.Errorf("actor_spec_bytes cannot be negative: %d", k.ActorSpecBytes)
		}
		if k.DormantActorPct < 0 || k.DormantActorPct > 100 {
			return fmt.Errorf("dormant_actor_pct must be in [0, 100]: %d", k.DormantActorPct)
		}
		if k.DormantActorCount < 0 {
			return fmt.Errorf("dormant_actor_count cannot be negative: %d", k.DormantActorCount)
		}
		if k.DormantActorPct > 0 && (k.DormantActorPrefix == "" || k.DormantActorCount == 0) {
			return fmt.Errorf("dormant_actor_pct (%d) requires dormant_actor_prefix and dormant_actor_count > 0", k.DormantActorPct)
		}
		return nil
	},
}

// initResumePaused ensures the atespace and returns the task. Each user
// creates and warms its own actor on its first iteration.
func initResumePaused(cfg *userclass.Config) (taskFn func(), shutdown func(context.Context)) {
	if cfg.Tracer == nil {
		cfg.Tracer = otel.Tracer("substrate-boomer/resumepaused")
	}
	rt := newRuntime(cfg)
	if err := rt.start(context.Background()); err != nil {
		slog.Error("fatal: resumepaused", slog.String("err", err.Error()))
		os.Exit(1)
	}
	return rt.iterate, rt.shutdown
}

type runtime struct {
	cfg *userclass.Config
	// users maps a boomer goroutine to the actor it cycles. Boomer gives a
	// task no user identity, so the goroutine stands in for the user. Go
	// never reuses a goroutine ID, so the entry of a user boomer stopped is
	// never looked up again; its actor stays paused until shutdown.
	users sync.Map // goroutineID -> actor name
	// actorsMu guards actors and templates, every resource created by this run, for shutdown.
	actorsMu  sync.Mutex
	actors    map[string]struct{}
	templates map[string]struct{}
	// actorSpecMode, actorSpecBytes, baseTemplate, and sharedTemplateRef are
	// fixed at start() from the initial knobs.
	actorSpecMode     string
	actorSpecBytes    int
	baseTemplate      *ateapi.ActorTemplate
	sharedTemplateRef *ateapi.ObjectRef
	// dormantLocks prevents concurrent users in the same worker from colliding on
	// the same pre-seeded dormant actor.
	dormantLocks [4096]sync.Mutex
	// limiter paces the resumes of every user when burst_size is 0. Its
	// burst of 1 spaces them evenly: Wait hands each caller the next slot
	// rather than releasing a second's budget at once.
	limiter *rate.Limiter
	// waveMu guards the wave schedule used when burst_size > 0.
	waveMu    sync.Mutex
	waveTime  time.Time
	waveCount int
	// retryBackoff spaces the retries of a delete.
	retryBackoff time.Duration
	// setupRetryWait is how long a user waits after its actor failed to
	// warm, so a failing setup does not loop on boomer's zero-delay
	// re-entry.
	setupRetryWait time.Duration
	// cycleMu guards closing and every cycles.Add, so no cycle or setup
	// starts once shutdown has begun waiting for the running ones.
	cycleMu sync.Mutex
	closing bool
	cycles  sync.WaitGroup
	// cycleCtx carries every cycle's and setup's RPCs; shutdown cancels it
	// when the running ones outlast their share of its budget.
	cycleCtx     context.Context
	cancelCycles context.CancelFunc
	// stopped is set when shutdown begins, after boomer.Run has returned.
	// Boomer may have stopped draining its stats channel by then, so a
	// sample sent to it could block for good once the buffer fills: from
	// then on, samples go to Prometheus only.
	stopped atomic.Bool
	// recordSuccess and recordFailure send a sample to both locust and
	// Prometheus while boomer runs.
	recordSuccess func(method, name, userClass string, latency time.Duration, responseBytes int64)
	recordFailure func(method, name, userClass string, latency time.Duration, errMsg string)
}

func newRuntime(cfg *userclass.Config) *runtime {
	cycleCtx, cancelCycles := context.WithCancel(context.Background())
	return &runtime{
		cfg:               cfg,
		actors:            map[string]struct{}{},
		templates:         map[string]struct{}{},
		sharedTemplateRef: &ateapi.ObjectRef{Atespace: templateAtespace, Name: templateName},
		limiter:           rate.NewLimiter(rate.Inf, 1),
		retryBackoff:      time.Second,
		setupRetryWait:    time.Second,
		cycleCtx:          cycleCtx,
		cancelCycles:      cancelCycles,
		recordSuccess:     bmetrics.RecordSuccess,
		recordFailure:     bmetrics.RecordFailure,
	}
}

// sleepCtx blocks for d or until ctx is done.
func sleepCtx(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}

// start ensures the atespace every actor is created in and, when an
// actor_spec_mode or actor_spec_bytes is set, loads the base template and
// creates any shared template needed for the run.
func (r *runtime) start(ctx context.Context) error {
	if err := r.ensureAtespace(ctx); err != nil {
		return fmt.Errorf("while ensuring atespace %s: %w", r.cfg.Atespace, err)
	}
	if r.cfg.Dyn != nil {
		k := dynconfig.Get[knobs](r.cfg.Dyn)
		r.actorSpecMode = k.ActorSpecMode
		r.actorSpecBytes = k.ActorSpecBytes
	}
	if r.actorSpecMode == "" && r.actorSpecBytes == 0 {
		return nil
	}
	tmpl, err := r.cfg.APIStub.GetActorTemplate(ctx, &ateapi.GetActorTemplateRequest{
		ActorTemplate: &ateapi.ObjectRef{Atespace: templateAtespace, Name: templateName},
	})
	if err != nil {
		return fmt.Errorf("while fetching base template %s/%s: %w", templateAtespace, templateName, err)
	}
	r.baseTemplate = tmpl
	if r.actorSpecMode == "" || r.actorSpecMode == actorSpecModeSharedTemplate {
		if r.actorSpecBytes > 0 {
			sharedName := "rp-shared-" + uuid.NewString()[:8]
			sharedTmpl := buildBenchmarkTemplate(r.baseTemplate, r.cfg.Atespace, sharedName, r.actorSpecBytes)
			if err := r.createTemplate(ctx, sharedTmpl); err != nil {
				return fmt.Errorf("while creating shared template %s: %w", sharedName, err)
			}
			r.trackTemplate(sharedName)
			r.sharedTemplateRef = &ateapi.ObjectRef{Atespace: r.cfg.Atespace, Name: sharedName}
		}
	}
	return nil
}

// iterate is the boomer task. A user's first iteration creates its actor and
// makes it cold; every later one runs a measured cycle on that actor.
func (r *runtime) iterate() {
	gid := boomerutil.GoroutineID()
	if v, ok := r.users.Load(gid); ok {
		r.cycle(v.(string))
		return
	}
	name, ok := r.setUp()
	if !ok {
		time.Sleep(r.setupRetryWait)
		return
	}
	r.users.Store(gid, name)
}

// setUp creates one actor and makes it cold. It is not paced, so its calls
// land in the step that added the user, recorded under their own names. An
// actor that fails to warm is deleted, and the user tries again on its next
// iteration.
func (r *runtime) setUp() (string, bool) {
	if !r.startCycle() {
		return "", false
	}
	defer r.cycles.Done()
	ctx := r.cycleCtx
	name := "rp-" + uuid.NewString()
	if err := r.create(ctx, name); err != nil {
		return "", false
	}
	r.track(name)
	if err := r.warm(ctx, name); err != nil {
		slog.Warn("resumepaused: actor did not warm; the user will retry",
			slog.String("actor", name), slog.String("err", err.Error()))
		if r.delete(ctx, name) == nil {
			r.untrack(name)
		}
		return "", false
	}
	return name, true
}

func (r *runtime) track(name string) {
	r.actorsMu.Lock()
	defer r.actorsMu.Unlock()
	r.actors[name] = struct{}{}
}

func (r *runtime) untrack(name string) {
	r.actorsMu.Lock()
	defer r.actorsMu.Unlock()
	delete(r.actors, name)
}

func (r *runtime) trackTemplate(name string) {
	r.actorsMu.Lock()
	defer r.actorsMu.Unlock()
	r.templates[name] = struct{}{}
}

// The template every actor is created from by default.
const (
	templateName     = "glutton"
	templateAtespace = "benchmark-workloads"
)

// create creates one actor according to the configured actor_spec_mode.
func (r *runtime) create(ctx context.Context, name string) error {
	switch r.actorSpecMode {
	case actorSpecModePerActorTemplate:
		tmplName := "tmpl-" + name
		tmpl := buildBenchmarkTemplate(r.baseTemplate, r.cfg.Atespace, tmplName, r.actorSpecBytes)
		if err := r.createTemplate(ctx, tmpl); err != nil {
			return err
		}
		r.trackTemplate(tmplName)
		return r.call(ctx, "CreateActor", func(ctx context.Context, trailer grpc.CallOption) error {
			_, err := r.cfg.APIStub.CreateActor(ctx, &ateapi.CreateActorRequest{
				Actor: &ateapi.Actor{
					Metadata:      &ateapi.ResourceMetadata{Atespace: r.cfg.Atespace, Name: name},
					ActorTemplate: &ateapi.ObjectRef{Atespace: r.cfg.Atespace, Name: tmplName},
				},
			}, trailer)
			return err
		})

	case actorSpecModeSelfContained:
		spec := buildBenchmarkSpec(r.baseTemplate, name, r.actorSpecBytes)
		return r.call(ctx, "CreateActor", func(ctx context.Context, trailer grpc.CallOption) error {
			_, err := r.cfg.APIStub.CreateActor(ctx, &ateapi.CreateActorRequest{
				Actor: &ateapi.Actor{
					Metadata:       &ateapi.ResourceMetadata{Atespace: r.cfg.Atespace, Name: name},
					WorkerSelector: proto.CloneOf(r.baseTemplate.GetWorkerSelector()),
					Spec:           spec,
				},
			}, trailer)
			return err
		})

	default:
		return r.call(ctx, "CreateActor", func(ctx context.Context, trailer grpc.CallOption) error {
			_, err := r.cfg.APIStub.CreateActor(ctx, &ateapi.CreateActorRequest{
				Actor: &ateapi.Actor{
					Metadata:      &ateapi.ResourceMetadata{Atespace: r.cfg.Atespace, Name: name},
					ActorTemplate: r.sharedTemplateRef,
				},
			}, trailer)
			return err
		})
	}
}

func (r *runtime) createTemplate(ctx context.Context, tmpl *ateapi.ActorTemplate) error {
	return r.call(ctx, "CreateActorTemplate", func(ctx context.Context, trailer grpc.CallOption) error {
		_, err := r.cfg.APIStub.CreateActorTemplate(ctx, &ateapi.CreateActorTemplateRequest{
			ActorTemplate: tmpl,
		}, trailer)
		return err
	})
}

func buildBenchmarkSpec(base *ateapi.ActorTemplate, seedKey string, targetBytes int) *ateapi.ActorSpec {
	spec := &ateapi.ActorSpec{
		Containers: cloneSlice(base.GetContainers()),
		Volumes:    cloneSlice(base.GetVolumes()),
		SnapshotConfig: &ateapi.SnapshotConfig{
			GoldenSnapshotConfig: &ateapi.GoldenSnapshotConfig{
				Mode: ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED,
			},
		},
		Resources: proto.CloneOf(base.GetResources()),
	}
	if base.GetSnapshotConfig() != nil {
		sc := proto.CloneOf(base.GetSnapshotConfig())
		sc.GoldenSnapshotConfig = &ateapi.GoldenSnapshotConfig{
			Mode: ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED,
		}
		spec.SnapshotConfig = sc
	}
	padContainersToTarget(spec.Containers, seedKey, targetBytes, func() int { return proto.Size(spec) })
	return spec
}

func buildBenchmarkTemplate(base *ateapi.ActorTemplate, atespace, name string, targetBytes int) *ateapi.ActorTemplate {
	spec := buildBenchmarkSpec(base, name, targetBytes)
	return &ateapi.ActorTemplate{
		Metadata:       &ateapi.ResourceMetadata{Atespace: atespace, Name: name},
		WorkerSelector: proto.CloneOf(base.GetWorkerSelector()),
		Containers:     spec.Containers,
		Volumes:        spec.Volumes,
		SnapshotConfig: spec.SnapshotConfig,
		Resources:      spec.Resources,
	}
}

func cloneSlice[T proto.Message](in []T) []T {
	if len(in) == 0 {
		return nil
	}
	out := make([]T, len(in))
	for i, m := range in {
		out[i] = proto.CloneOf(m)
	}
	return out
}

// padContainersToTarget appends realistic high-entropy env vars to containers[0]
// until sizeFn() reaches targetBytes, keeping within Container.env maxItems (32).
func padContainersToTarget(containers []*ateapi.Container, seedKey string, targetBytes int, sizeFn func() int) {
	if targetBytes <= 0 || len(containers) == 0 {
		return
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(seedKey))
	rng := rand.New(rand.NewPCG(h.Sum64(), uint64(targetBytes)))
	randHex := func(n int) string {
		const hexChars = "0123456789abcdef"
		b := make([]byte, n)
		for i := range b {
			b[i] = hexChars[rng.IntN(len(hexChars))]
		}
		return string(b)
	}

	c := containers[0]
	const maxEnvItems = 32
	for idx := 0; sizeFn() < targetBytes && len(c.Env) < maxEnvItems; idx++ {
		remaining := targetBytes - sizeFn()
		valLen := min(max(remaining-20, 64), 512)
		c.Env = append(c.Env, &ateapi.EnvVar{
			Name:  fmt.Sprintf("BENCH_CFG_%02d", idx),
			Value: randHex(valLen),
		})
	}
}

// warm makes a new actor cold: a first resume, then a pause.
func (r *runtime) warm(ctx context.Context, name string) error {
	if err := r.resume(ctx, "ResumeActorWarmup", name); err != nil {
		return err
	}
	return r.pause(ctx, "Warmup", name)
}

// cycle is one paced cold resume of the user's actor, then the pause that
// makes it cold again. Only the resume is paced, so the target rate is cold
// resumes per second. When dormant_actor_pct > 0, that percentage of cycles
// instead wakes a random pre-seeded dormant actor, whose rows PostgreSQL
// has likely not cached, and records it as ResumeActorDormant and
// SuspendActorAsyncDormant. A seeded actor has no snapshot, so its first
// resume boots it.
func (r *runtime) cycle(name string) {
	ctx := r.cycleCtx
	r.pace(ctx)
	if !r.startCycle() {
		return
	}
	defer r.cycles.Done()

	target := name
	resumeMetric := "ResumeActorCold"
	pauseSuffix := ""
	var unlock func()

	if r.cfg.Dyn != nil {
		if k := dynconfig.Get[knobs](r.cfg.Dyn); k.DormantActorPct > 0 && k.DormantActorCount > 0 && k.DormantActorPrefix != "" {
			if rand.IntN(100) < k.DormantActorPct {
				idx := rand.IntN(k.DormantActorCount)
				mu := &r.dormantLocks[idx%len(r.dormantLocks)]
				mu.Lock()
				unlock = mu.Unlock
				target = fmt.Sprintf("%s%09d", k.DormantActorPrefix, idx)
				resumeMetric = "ResumeActorDormant"
				pauseSuffix = "Dormant"
			}
		}
	}
	if unlock != nil {
		defer unlock()
	}

	err := r.resume(ctx, resumeMetric, target)
	if err == nil {
		err = r.pause(ctx, pauseSuffix, target)
	}
	if err != nil {
		// The actor may have been left running. Pausing it again makes it
		// cold for the next cycle.
		r.recover(ctx, target)
	}
}

// recover suspends an actor asynchronously after a failed cycle, so it is cold
// for the next one. It is load on the server like any other call, so it is
// recorded, as SuspendActorAsyncRecovery to keep it apart from the measured
// suspends. An actor already suspended fails it with FailedPrecondition; the
// actor is cold, which is all recovery wants, so that counts as a success.
func (r *runtime) recover(ctx context.Context, name string) {
	_ = r.call(ctx, "SuspendActorAsyncRecovery", func(ctx context.Context, trailer grpc.CallOption) error {
		_, err := r.cfg.APIStub.SuspendActor(ctx, &ateapi.SuspendActorRequest{
			Actor:   r.ref(name),
			Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS},
		}, trailer)
		if status.Code(err) == codes.FailedPrecondition {
			return nil
		}
		return err
	})
}

// startCycle registers a cycle or setup with shutdown, or reports false once
// shutdown has begun.
func (r *runtime) startCycle() bool {
	r.cycleMu.Lock()
	defer r.cycleMu.Unlock()
	if r.closing {
		return false
	}
	r.cycles.Add(1)
	return true
}

// pace blocks until the next resume slot. When BurstSize is 0, the limiter
// spaces resumes one by one at TargetRPS (zero means unpaced). When BurstSize
// is positive, up to BurstSize callers sleep until the same wave boundary,
// spaced by BurstSize/TargetRPS seconds.
func (r *runtime) pace(ctx context.Context) {
	k := dynconfig.Get[knobs](r.cfg.Dyn)
	if k.BurstSize > 0 {
		r.waveMu.Lock()
		now := time.Now()
		r.waveTime, r.waveCount = waveSlot(now, r.waveTime, r.waveCount, k.BurstSize, k.TargetRPS)
		slot := r.waveTime
		r.waveMu.Unlock()
		sleepCtx(ctx, slot.Sub(now))
		return
	}
	want := rate.Inf
	if k.TargetRPS > 0 {
		want = rate.Limit(k.TargetRPS)
	}
	if r.limiter.Limit() != want {
		r.limiter.SetLimit(want)
	}
	_ = r.limiter.Wait(ctx)
}

// waveSlot returns the wave boundary at which a caller arriving at now should
// fire its resume, along with the updated caller count for that boundary. At
// most burstSize callers share one boundary, and boundaries sit on a grid
// spaced by burstSize/targetRPS seconds.
func waveSlot(now, waveTime time.Time, waveCount, burstSize int, targetRPS float64) (slot time.Time, nextCount int) {
	period := time.Duration(float64(time.Second) * float64(burstSize) / targetRPS)
	if period <= 0 {
		return now, waveCount
	}
	switch {
	case waveTime.IsZero():
		waveTime = now.Add(period)
		waveCount = 0
	case !now.Before(waveTime):
		steps := (now.Sub(waveTime))/period + 1
		waveTime = waveTime.Add(steps * period)
		waveCount = 0
	case waveCount >= burstSize:
		waveTime = waveTime.Add(period)
		waveCount = 0
	}
	waveCount++
	return waveTime, waveCount
}

// errAlreadyRunning marks a ResumeActor that found its actor running, so no
// cold resume happened and the sample must not count as one.
var errAlreadyRunning = errors.New("actor was already running: not a cold resume")

// resume calls ResumeActor. A response that reports no resume happened fails
// the sample with errAlreadyRunning.
func (r *runtime) resume(ctx context.Context, metricName, name string) error {
	return r.call(ctx, metricName, func(ctx context.Context, trailer grpc.CallOption) error {
		resp, err := r.cfg.APIStub.ResumeActor(ctx, &ateapi.ResumeActorRequest{
			Actor: r.ref(name),
		}, trailer)
		if err == nil && !resp.GetResumed() {
			return errAlreadyRunning
		}
		return err
	})
}

// pause suspends an actor asynchronously, keeping its snapshot on the node.
// suffix keeps warm-up calls apart from the measured ones.
func (r *runtime) pause(ctx context.Context, suffix, name string) error {
	return r.call(ctx, "SuspendActorAsync"+suffix, func(ctx context.Context, trailer grpc.CallOption) error {
		_, err := r.cfg.APIStub.SuspendActor(ctx, &ateapi.SuspendActorRequest{
			Actor:   r.ref(name),
			Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS},
		}, trailer)
		return err
	})
}

// shutdown waits for the running cycles and setups, then deletes every
// actor. Boomer stops scheduling tasks before shutdown but does not wait for
// the ones in flight, and a delete that races one of them loses the actor
// lease and fails with Aborted. The running ones get half of ctx's remaining
// time; any still running then are canceled, so a hung RPC cannot spend the
// time the deletes need. DeleteActor removes an actor in any state, so a
// canceled cycle or setup still leaves nothing behind.
func (r *runtime) shutdown(ctx context.Context) {
	r.stopped.Store(true)
	r.cycleMu.Lock()
	r.closing = true
	r.cycleMu.Unlock()
	drained := make(chan struct{})
	go func() {
		r.cycles.Wait()
		close(drained)
	}()
	drainCtx := ctx
	if deadline, ok := ctx.Deadline(); ok {
		var cancel context.CancelFunc
		drainCtx, cancel = context.WithTimeout(ctx, time.Until(deadline)/2)
		defer cancel()
	}
	select {
	case <-drained:
	case <-drainCtx.Done():
		r.cancelCycles()
		select {
		case <-drained:
		case <-ctx.Done():
		}
	}
	defer r.cancelCycles()

	r.actorsMu.Lock()
	names := slices.Collect(maps.Keys(r.actors))
	r.actors = map[string]struct{}{}
	tmplNames := slices.Collect(maps.Keys(r.templates))
	r.templates = map[string]struct{}{}
	r.actorsMu.Unlock()

	const parallelism = 16
	sem := make(chan struct{}, parallelism)
	var wg sync.WaitGroup
	var leftMu sync.Mutex
	left := 0
	for _, name := range names {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			if r.delete(ctx, name) != nil {
				leftMu.Lock()
				left++
				leftMu.Unlock()
			}
		}()
	}
	wg.Wait()
	if left > 0 {
		slog.Warn("resumepaused: actors left behind after shutdown",
			slog.Int("count", left), slog.String("atespace", r.cfg.Atespace))
	}
	for _, tmplName := range tmplNames {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			_ = r.call(ctx, "DeleteActorTemplate", func(ctx context.Context, trailer grpc.CallOption) error {
				_, err := r.cfg.APIStub.DeleteActorTemplate(ctx, &ateapi.DeleteActorTemplateRequest{
					ActorTemplate: r.ref(tmplName),
				}, trailer)
				return err
			})
		}()
	}
	wg.Wait()
}

// delete deletes an actor, retrying while another operation holds its lease.
func (r *runtime) delete(ctx context.Context, name string) error {
	const attempts = 5
	var err error
	for attempt := range attempts {
		if attempt > 0 {
			select {
			case <-time.After(r.retryBackoff):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		err = r.call(ctx, "DeleteActor", func(ctx context.Context, trailer grpc.CallOption) error {
			_, err := r.cfg.APIStub.DeleteActor(ctx, &ateapi.DeleteActorRequest{
				Actor: r.ref(name),
			}, trailer)
			return err
		})
		if c := status.Code(err); c != codes.Aborted && c != codes.Unavailable {
			return err
		}
	}
	return err
}

func (r *runtime) ref(name string) *ateapi.ObjectRef {
	return &ateapi.ObjectRef{Atespace: r.cfg.Atespace, Name: name}
}

func (r *runtime) ensureAtespace(ctx context.Context) error {
	return r.call(ctx, "CreateAtespace", func(ctx context.Context, trailer grpc.CallOption) error {
		_, err := r.cfg.APIStub.CreateAtespace(ctx, &ateapi.CreateAtespaceRequest{
			Atespace: &ateapi.Atespace{
				Metadata: &ateapi.ResourceMetadata{Name: r.cfg.Atespace},
			},
		}, trailer)
		if status.Code(err) == codes.AlreadyExists {
			return nil
		}
		return err
	})
}

// call times one unary RPC and reports it. The client latency goes to locust
// and Prometheus; for a successful call, the server's own elapsed time, from
// the trailer that ateinterceptors.ServerUnaryInterceptor sets, goes to
// Prometheus as a second histogram, so the gap between the two is network
// and client time. Failures stay out of it: the server histogram has no
// status, and a call cut off by its deadline brings back no trailer. do
// passes trailer to its RPC so the trailer is captured.
func (r *runtime) call(ctx context.Context, name string, do func(ctx context.Context, trailer grpc.CallOption) error) error {
	ctx, span := r.cfg.Tracer.Start(ctx, name)
	defer span.End()

	start := time.Now()
	var tr metadata.MD
	err := do(ctx, grpc.Trailer(&tr))
	latency := time.Since(start)

	boomerutil.LogSampledTrace(span, name, latency, boomerutil.SourceClient, err)
	r.record(name, latency, err)
	if err == nil {
		if serverLatency, source := boomerutil.ElapsedFromMD(tr, ateinterceptors.ServerElapsedTrailer, 0); source == boomerutil.SourceServer {
			bmetrics.RecordServerLatency("grpc", name, userClass, serverLatency)
		}
	}
	return err
}

// record reports one sample: to locust and Prometheus while boomer runs, to
// Prometheus only once shutdown has begun.
func (r *runtime) record(name string, latency time.Duration, err error) {
	stopped := r.stopped.Load()
	switch {
	case err != nil && stopped:
		bmetrics.RecordPromFailure("grpc", name, userClass, latency)
	case err != nil:
		r.recordFailure("grpc", name, userClass, latency, err.Error())
	case stopped:
		bmetrics.RecordPromSuccess("grpc", name, userClass, latency)
	default:
		r.recordSuccess("grpc", name, userClass, latency, 0)
	}
}
