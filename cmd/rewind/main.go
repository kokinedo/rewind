// Command rewind is the single binary: API server, worker, effect service,
// client CLI, simulator and chaos harness.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kokinedo/rewind/internal/api"
	"github.com/kokinedo/rewind/internal/core"
	"github.com/kokinedo/rewind/internal/effects"
	"github.com/kokinedo/rewind/internal/engine"
	"github.com/kokinedo/rewind/internal/node"
	"github.com/kokinedo/rewind/internal/pgutil"
	"github.com/kokinedo/rewind/internal/store/pgstore"
	"github.com/kokinedo/rewind/internal/supervisor"
)

const usage = `rewind: a durable agent runtime with time travel

Services
  dev         start everything: effect service, API server, 3 workers
  server      API server (add --workers N to supervise workers it can kill)
  worker      one worker process
  effectd     the external effect service (payments + mail)
  migrate     apply the engine schema

Client (talks to the API, default http://localhost:8101)
  run         start a run             rewind run --model careful --wait
  list        list runs
  get         show a run step by step rewind get <run> [--upto N] [--json]
  fork        fork a run at a step    rewind fork <run> --at 6 --model fast --wait
  watch       stream a run's events
  verify      re-derive a run's recorded decisions from its journal
  workers     list supervised workers
  kill        kill a supervised worker (no cleanup, like SIGKILL)

Proof
  sim         deterministic simulation   rewind sim --seeds 10000
  chaos       real-process chaos test    rewind chaos --runs 400
  record-demo record real runs for the static demo bundle

Run "rewind <command> -h" for flags.
`

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

var (
	defaultDSN     = env("REWIND_DSN", "postgres://rewind:rewind@localhost:5441/rewind?sslmode=disable")
	defaultFxDSN   = env("REWIND_EFFECTS_DSN", "postgres://rewind:rewind@localhost:5441/rewind_effects?sslmode=disable")
	defaultFxURL   = env("REWIND_EFFECTS_URL", "http://localhost:8111")
	defaultAPI     = env("REWIND_API", "http://localhost:8101")
	defaultAPIAddr = env("REWIND_ADDR", "127.0.0.1:8101")
	defaultFxAddr  = env("REWIND_EFFECTS_ADDR", "127.0.0.1:8111")
)

func main() {
	log.SetFlags(log.Ltime | log.Lmicroseconds)
	if len(os.Args) < 2 {
		fmt.Print(usage)
		os.Exit(2)
	}
	cmds := map[string]func([]string) error{
		"dev": cmdDev, "server": cmdServer, "worker": cmdWorker, "effectd": cmdEffectd, "migrate": cmdMigrate,
		"run": cmdRun, "list": cmdList, "get": cmdGet, "fork": cmdFork, "watch": cmdWatch, "verify": cmdVerify,
		"workers": cmdWorkers, "kill": cmdKill, "sim": cmdSim, "chaos": cmdChaos, "record-demo": cmdRecordDemo,
	}
	cmd, ok := cmds[os.Args[1]]
	if !ok {
		fmt.Print(usage)
		os.Exit(2)
	}
	if err := cmd(os.Args[2:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, "rewind:", err)
		os.Exit(1)
	}
}

func signalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt)
}

// parseSpan parses "40ms" or "10ms-60ms".
func parseSpan(s string) (lo, hi time.Duration, err error) {
	if s == "" || s == "0" {
		return 0, 0, nil
	}
	a, b, found := strings.Cut(s, "-")
	if lo, err = time.ParseDuration(a); err != nil {
		return
	}
	hi = lo
	if found {
		hi, err = time.ParseDuration(b)
	}
	return
}

func openStore(ctx context.Context, dsn string) (*pgstore.Store, error) {
	if err := pgutil.EnsureDatabase(ctx, dsn); err != nil {
		return nil, fmt.Errorf("postgres at %s: %w (start it with `docker compose up -d`)", redact(dsn), err)
	}
	st, err := pgstore.Open(ctx, dsn)
	if err != nil {
		return nil, err
	}
	if err := st.Migrate(ctx); err != nil {
		st.Close()
		return nil, fmt.Errorf("migrate: %w", err)
	}
	return st, nil
}

func redact(dsn string) string {
	if i := strings.Index(dsn, "@"); i >= 0 {
		return "postgres://…" + dsn[i:]
	}
	return dsn
}

func cmdMigrate(args []string) error {
	fs := flag.NewFlagSet("migrate", flag.ContinueOnError)
	dsn := fs.String("dsn", defaultDSN, "engine database")
	if err := fs.Parse(args); err != nil {
		return err
	}
	st, err := openStore(context.Background(), *dsn)
	if err != nil {
		return err
	}
	st.Close()
	fmt.Println("schema is up to date")
	return nil
}

func cmdEffectd(args []string) error {
	fs := flag.NewFlagSet("effectd", flag.ContinueOnError)
	addr := fs.String("addr", defaultFxAddr, "listen address")
	dsn := fs.String("dsn", defaultFxDSN, "the effect service's own database")
	noDedupe := fs.Bool("no-dedupe", false, "disable idempotency-key deduplication (negative control)")
	latency := fs.String("latency", "0", "response latency, e.g. 5ms-40ms")
	failBefore := fs.Float64("fail-before", 0, "probability of failing without applying")
	failAfter := fs.Float64("fail-after", 0, "probability of applying and then failing")
	seed := fs.Int64("fault-seed", 1, "seed for injected faults")
	supervised := fs.Bool("supervised", false, "exit when stdin closes")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *supervised {
		supervisor.ExitWhenStdinCloses()
	}
	ctx, cancel := signalContext()
	defer cancel()
	if err := pgutil.EnsureDatabase(ctx, *dsn); err != nil {
		return err
	}
	pool, err := pgxpool.New(ctx, *dsn)
	if err != nil {
		return err
	}
	defer pool.Close()
	storage := &effects.PGStorage{Pool: pool}
	if err := storage.Migrate(ctx); err != nil {
		return err
	}
	lo, hi, err := parseSpan(*latency)
	if err != nil {
		return err
	}
	srv := &effects.Server{Svc: &effects.Service{Storage: storage, Dedupe: !*noDedupe}, Reset: storage.Reset,
		Faults: effects.Faults{MinLatency: lo, MaxLatency: hi, FailBefore: *failBefore, FailAfter: *failAfter, Seed: *seed}}
	log.Printf("effectd listening on %s (dedupe=%v)", *addr, !*noDedupe)
	return serve(ctx, *addr, srv.Handler())
}

func serve(ctx context.Context, addr string, h http.Handler) error {
	hs := &http.Server{Addr: addr, Handler: h}
	errc := make(chan error, 1)
	go func() { errc <- hs.ListenAndServe() }()
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
		sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = hs.Shutdown(sctx)
		return nil
	}
}

// workerFlags are shared by `worker` and by the commands that spawn workers.
type workerFlags struct {
	dsn, fxURL, modelLatency          *string
	slots                             *int
	leaseTTL, heartbeat, poll, stallD *time.Duration
	stallRate                         *float64
	holdTool                          *string
	holdFor                           *time.Duration
}

func addWorkerFlags(fs *flag.FlagSet) workerFlags {
	return workerFlags{
		dsn:          fs.String("dsn", defaultDSN, "engine database"),
		fxURL:        fs.String("effects-url", defaultFxURL, "effect service base URL"),
		modelLatency: fs.String("model-latency", "0", "simulated latency of the scripted models, e.g. 200ms-600ms"),
		slots:        fs.Int("slots", 4, "concurrent runs per worker"),
		leaseTTL:     fs.Duration("lease-ttl", 5*time.Second, "lease duration without a heartbeat"),
		heartbeat:    fs.Duration("heartbeat", time.Second, "heartbeat interval"),
		poll:         fs.Duration("poll", 200*time.Millisecond, "idle poll interval"),
		stallRate:    fs.Float64("stall-rate", 0, "chaos: per-commit probability of freezing past the lease"),
		stallD:       fs.Duration("stall-for", 0, "chaos: how long a stall lasts"),
		holdTool:     fs.String("hold-tool", "", "demo: after this tool executes, wait --hold-for before committing its step"),
		holdFor:      fs.Duration("hold-for", 0, "demo: see --hold-tool"),
	}
}

// args renders the flags for a child worker process.
func (w workerFlags) args(id string) []string {
	return []string{"worker", "--id", id, "--dsn", *w.dsn, "--effects-url", *w.fxURL, "--model-latency", *w.modelLatency,
		"--slots", fmt.Sprint(*w.slots), "--lease-ttl", w.leaseTTL.String(), "--heartbeat", w.heartbeat.String(), "--poll", w.poll.String(),
		"--stall-rate", fmt.Sprint(*w.stallRate), "--stall-for", w.stallD.String(),
		"--hold-tool", *w.holdTool, "--hold-for", w.holdFor.String(), "--supervised"}
}

func cmdWorker(args []string) error {
	fs := flag.NewFlagSet("worker", flag.ContinueOnError)
	id := fs.String("id", "", "worker ID (required)")
	wf := addWorkerFlags(fs)
	supervised := fs.Bool("supervised", false, "exit when stdin closes")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *id == "" {
		return errors.New("--id is required")
	}
	if *supervised {
		supervisor.ExitWhenStdinCloses()
	}
	ctx, cancel := signalContext()
	defer cancel()
	st, err := openStore(ctx, *wf.dsn)
	if err != nil {
		return err
	}
	defer st.Close()
	lo, hi, err := parseSpan(*wf.modelLatency)
	if err != nil {
		return err
	}
	cfg := engine.DefaultConfig()
	cfg.LeaseTTL, cfg.HeartbeatEvery, cfg.PollEvery, cfg.Slots = *wf.leaseTTL, *wf.heartbeat, *wf.poll, *wf.slots
	eng := node.NewEngine(st, node.Config{WorkerID: *id, EffectsURL: *wf.fxURL, Engine: cfg, ModelLatencyMin: lo, ModelLatencyMax: hi,
		StallRate: *wf.stallRate, StallFor: *wf.stallD, HoldTool: *wf.holdTool, HoldFor: *wf.holdFor, Logf: log.Printf})
	_ = st.RecordEvent(ctx, core.Event{Type: core.EvWorkerStarted, WorkerID: *id, Data: core.MustJSON(map[string]any{"pid": os.Getpid()})})
	log.Printf("worker %s started (pid %d, %d slots, lease ttl %s)", *id, os.Getpid(), cfg.Slots, cfg.LeaseTTL)
	eng.RunWorker(ctx, *id)
	return nil
}

func selfBinary() string {
	exe, err := os.Executable()
	if err != nil {
		return os.Args[0]
	}
	return exe
}

func cmdServer(args []string) error { return serverMain("server", args, 0, false) }
func cmdDev(args []string) error    { return serverMain("dev", args, 3, true) }

func serverMain(name string, args []string, defWorkers int, defEffectd bool) error {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	addr := fs.String("addr", defaultAPIAddr, "API listen address")
	workers := fs.Int("workers", defWorkers, "worker processes to supervise")
	withFx := fs.Bool("effectd", defEffectd, "also run the effect service as a child process")
	fxAddr := fs.String("effects-addr", defaultFxAddr, "effect service listen address (with --effectd)")
	fxDSN := fs.String("effects-dsn", defaultFxDSN, "effect service database (with --effectd)")
	restart := fs.Duration("restart-after", 8*time.Second, "restart a dead worker after this long (0 = never)")
	logDir := fs.String("log-dir", "", "write child process logs here (default: discard)")
	wf := addWorkerFlags(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	ctx, cancel := signalContext()
	defer cancel()
	st, err := openStore(ctx, *wf.dsn)
	if err != nil {
		return err
	}
	defer st.Close()
	srv := &api.Server{Store: st}
	if name == "dev" {
		// Slow the scripted models down enough to watch a run and to land a
		// kill in the middle of one, unless the caller chose a latency.
		set := false
		fs.Visit(func(f *flag.Flag) { set = set || f.Name == "model-latency" })
		if !set {
			*wf.modelLatency = "300ms-900ms"
		}
	}
	if *withFx {
		fx := &supervisor.Supervisor{Binary: selfBinary(), LogDir: *logDir, RestartAfter: func() time.Duration { return time.Second }}
		defer fx.StopAll()
		if err := fx.Start("effectd", "effectd", "--addr", *fxAddr, "--dsn", *fxDSN, "--latency", "20ms-80ms", "--supervised"); err != nil {
			return err
		}
		log.Printf("effect service on http://%s", *fxAddr)
	}
	if *workers > 0 {
		sup := &supervisor.Supervisor{Binary: selfBinary(), LogDir: *logDir}
		if *restart > 0 {
			sup.RestartAfter = func() time.Duration { return *restart }
		}
		defer sup.StopAll()
		for i := 1; i <= *workers; i++ {
			id := fmt.Sprintf("w%d", i)
			if err := sup.Start(id, wf.args(id)...); err != nil {
				return err
			}
		}
		srv.Workers = sup
		log.Printf("supervising %d workers (model latency %s, lease ttl %s)", *workers, *wf.modelLatency, *wf.leaseTTL)
	}
	log.Printf("API on http://%s", *addr)
	return serve(ctx, *addr, srv.Handler())
}
