// Command ledger runs the clinical-trial event ledger.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/app"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/bench"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/config"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/event"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/httpapi"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/kafka"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/projector"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/rebuild"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/schemareg"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/synthetic"
)

const version = "0.1.0"

func main() {
	setupLogging()
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cfg, err := config.FromEnv()
	if err != nil {
		fatal(err)
	}
	switch os.Args[1] {
	case "serve":
		cmdServe(cfg, os.Args[2:])
	case "produce":
		cmdProduce(cfg, os.Args[2:])
	case "rebuild":
		cmdRebuild(cfg, os.Args[2:])
	case "inject":
		cmdInject(cfg, os.Args[2:])
	case "bench":
		cmdBench(cfg, os.Args[2:])
	case "init":
		cmdInit(cfg, os.Args[2:])
	case "reset":
		cmdReset(cfg, os.Args[2:])
	case "version":
		fmt.Println(version)
	case "help", "-h", "--help":
		usage()
	default:
		usage()
		os.Exit(2)
	}
}

func cmdServe(cfg config.Config, args []string) {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	_ = fs.Parse(args)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	rt, err := app.Bootstrap(ctx, cfg, true)
	if err != nil {
		fatal(err)
	}
	defer rt.Close()

	proj, err := projector.New(projector.Options{
		Brokers: cfg.Brokers, Topic: cfg.Topic, DLQTopic: cfg.DLQTopic, Group: cfg.Group,
		Store: rt.Store, SchemaRegistry: rt.SR, DLQ: rt.DLQ, Admin: rt.Admin,
		Metrics: rt.Metrics, DedupTTL: cfg.DedupTTL, LagInterval: cfg.LagInterval,
	})
	if err != nil {
		fatal(err)
	}
	defer proj.Close()

	api := httpapi.New(httpapi.Options{
		Store: rt.Store, Metrics: rt.Metrics, Admin: rt.Admin, Producer: rt.Producer,
		Topic: cfg.Topic, Group: cfg.Group, ThrottleURL: cfg.ThrottleURL,
		ThrottleLimit: cfg.ThrottleLimit, ThrottleWindowMS: cfg.ThrottleWindowMS,
		ThrottleFailOpen: cfg.ThrottleFailOpen,
	})

	errCh := make(chan error, 2)
	go func() { errCh <- proj.Run(ctx) }()

	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           api.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		slog.Info("ledger serving", "http", cfg.HTTPAddr, "topic", cfg.Topic, "group", cfg.Group)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
	case err := <-errCh:
		if err != nil {
			slog.Error("serve stopped", "err", err)
		}
		stop()
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	_ = srv.Shutdown(shutdownCtx)
	cancel()
	slog.Info("ledger stopped")
}

type produceOpts struct {
	Rate     int
	Duration time.Duration
	Count    int
	Dup      float64
	V1       float64
	Change   float64
	Seed     int64
}

type produceStats struct {
	Events, Duplicates, V1, Changes int
}

func cmdProduce(cfg config.Config, args []string) {
	fs := flag.NewFlagSet("produce", flag.ExitOnError)
	rate := fs.Int("rate", cfg.BenchRate, "events per minute")
	duration := fs.Duration("duration", cfg.BenchDuration, "run duration")
	count := fs.Int("count", 0, "produce N report events then exit (overrides duration)")
	dup := fs.Float64("dup", cfg.DuplicateRate, "duplicate injection rate")
	v1 := fs.Float64("v1", cfg.V1Rate, "v1 writer schema rate")
	change := fs.Float64("change", cfg.ChangeRate, "severity-change rate")
	seed := fs.Int64("seed", cfg.Seed, "random seed")
	_ = fs.Parse(args)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	rt, err := app.Bootstrap(ctx, cfg, true)
	if err != nil {
		fatal(err)
	}
	defer rt.Close()

	st, err := produceLoop(ctx, rt.Producer, produceOpts{
		Rate: *rate, Duration: *duration, Count: *count,
		Dup: *dup, V1: *v1, Change: *change, Seed: *seed,
	})
	if err != nil {
		fatal(err)
	}
	b, _ := json.MarshalIndent(st, "", "  ")
	fmt.Println(string(b))
}

func produceLoop(ctx context.Context, prod *kafka.Producer, opts produceOpts) (produceStats, error) {
	var st produceStats
	if opts.Rate <= 0 {
		return st, fmt.Errorf("rate must be > 0")
	}
	gen := synthetic.New(opts.Seed)
	rng := rand.New(rand.NewSource(opts.Seed ^ 0x5DEECE66D))
	recent := make([]event.Reported, 0, 1000)
	deadline := time.Now().Add(opts.Duration)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	budget := 0
	reports := 0

	for {
		select {
		case <-ctx.Done():
			return st, nil
		case <-ticker.C:
			if opts.Count > 0 && reports >= opts.Count {
				return st, nil
			}
			if opts.Count == 0 && time.Now().After(deadline) {
				return st, nil
			}
			budget += opts.Rate
			n := budget / 60
			budget -= n * 60
			if n <= 0 {
				continue
			}
			if opts.Count > 0 && reports+n > opts.Count {
				n = opts.Count - reports
			}
			records := make([]*kgo.Record, 0, n)
			for i := 0; i < n; i++ {
				now := time.Now().UTC()
				r := gen.Reported(now)
				useV1 := rng.Float64() < opts.V1
				rec, err := prod.RecordReported(r, useV1)
				if err != nil {
					return st, err
				}
				records = append(records, rec)
				st.Events++
				reports++
				if useV1 {
					st.V1++
				}
				if rng.Float64() < opts.Dup {
					dupRec, err := prod.RecordReported(r, useV1)
					if err != nil {
						return st, err
					}
					records = append(records, dupRec)
					st.Events++
					st.Duplicates++
				}
				recent = append(recent, r)
				if len(recent) > 1000 {
					recent = recent[1:]
				}
				if len(recent) > 0 && rng.Float64() < opts.Change {
					prev := recent[rng.Intn(len(recent))]
					sc := gen.SeverityChanged(prev, now)
					scRec, err := prod.RecordSeverityChanged(sc)
					if err != nil {
						return st, err
					}
					records = append(records, scRec)
					st.Events++
					st.Changes++
				}
			}
			if err := prod.ProduceBatch(ctx, records); err != nil {
				return st, err
			}
			slog.Info("produced", "events", st.Events, "duplicates", st.Duplicates,
				"v1", st.V1, "changes", st.Changes)
		}
	}
}

func cmdRebuild(cfg config.Config, args []string) {
	fs := flag.NewFlagSet("rebuild", flag.ExitOnError)
	_ = fs.Parse(args)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	rt, err := app.Bootstrap(ctx, cfg, false)
	if err != nil {
		fatal(err)
	}
	defer rt.Close()

	res, err := rebuild.New(rebuild.Options{
		Brokers: cfg.Brokers, Topic: cfg.Topic, Store: rt.Store, SchemaRegistry: rt.SR,
		Metrics: rt.Metrics, Batch: cfg.RebuildBatch, Timeout: cfg.RebuildTimeout,
	}).Run(ctx)
	if err != nil {
		fatal(err)
	}
	b, _ := json.MarshalIndent(res, "", "  ")
	fmt.Println(string(b))
}

func cmdInject(cfg config.Config, args []string) {
	fs := flag.NewFlagSet("inject", flag.ExitOnError)
	_ = fs.Parse(args)
	if fs.NArg() < 1 {
		fatal(errors.New("usage: ledger inject <duplicate|malformed|schema-mismatch>"))
	}
	mode := fs.Arg(0)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	rt, err := app.Bootstrap(ctx, cfg, true)
	if err != nil {
		fatal(err)
	}
	defer rt.Close()

	gen := synthetic.New(time.Now().UnixNano())
	switch mode {
	case "duplicate":
		r := gen.Reported(time.Now().UTC())
		rec1, err := rt.Producer.RecordReported(r, false)
		if err != nil {
			fatal(err)
		}
		rec2, err := rt.Producer.RecordReported(r, false)
		if err != nil {
			fatal(err)
		}
		if err := rt.Producer.ProduceBatch(ctx, []*kgo.Record{rec1, rec2}); err != nil {
			fatal(err)
		}
		fmt.Printf("injected duplicate eventId=%s aggregateId=%s\n", r.EventID, r.AggregateID)

	case "malformed":
		raw, err := kafka.NewRawProducer(cfg.Brokers, cfg.Topic)
		if err != nil {
			fatal(err)
		}
		defer raw.Close()
		if err := raw.Produce(ctx, &kgo.Record{
			Topic: cfg.Topic, Key: []byte("inject-malformed"),
			Value: []byte("this-is-not-a-confluent-wire-format-avro-message"),
		}); err != nil {
			fatal(err)
		}
		fmt.Println("injected malformed record; check the DLQ and ledger_events_invalid_total")

	case "schema-mismatch":
		const bogus = `{"type":"record","name":"Bogus","namespace":"com.mojib.bogus","fields":[{"name":"foo","type":"string"}]}`
		id, err := rt.SR.Register(ctx, "clinical.Bogus-value", bogus)
		if err != nil {
			fatal(err)
		}
		payload, err := schemareg.Marshal(bogus, struct {
			Foo string `avro:"foo"`
		}{Foo: "bar"})
		if err != nil {
			fatal(err)
		}
		raw, err := kafka.NewRawProducer(cfg.Brokers, cfg.Topic)
		if err != nil {
			fatal(err)
		}
		defer raw.Close()
		if err := raw.Produce(ctx, &kgo.Record{
			Topic: cfg.Topic, Key: []byte("inject-schema-mismatch"),
			Value: schemareg.Encode(id, payload),
		}); err != nil {
			fatal(err)
		}
		fmt.Printf("injected schema-mismatch record with bogus schema id=%d\n", id)

	default:
		fatal(fmt.Errorf("unknown inject mode %q", mode))
	}
}

func cmdReset(cfg config.Config, args []string) {
	fs := flag.NewFlagSet("reset", flag.ExitOnError)
	_ = fs.Parse(args)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	rt, err := app.Bootstrap(ctx, cfg, false)
	if err != nil {
		fatal(err)
	}
	defer rt.Close()
	if err := rt.Store.ResetAll(ctx); err != nil {
		fatal(err)
	}
	fmt.Println("reset ok")
}

func cmdInit(cfg config.Config, args []string) {
	fs := flag.NewFlagSet("init", flag.ExitOnError)
	_ = fs.Parse(args)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	rt, err := app.Bootstrap(ctx, cfg, true)
	if err != nil {
		fatal(err)
	}
	defer rt.Close()

	ids := rt.Producer.SchemaIDs()
	fmt.Printf("postgres:         %s\n", cfg.PostgresDSN)
	fmt.Printf("kafka:            %v\n", cfg.Brokers)
	fmt.Printf("topic:            %s\n", cfg.Topic)
	fmt.Printf("dlq:              %s\n", cfg.DLQTopic)
	fmt.Printf("schema registry:  %s\n", cfg.SchemaRegistryURL)
	fmt.Printf("schema ids:       reported_v1=%d reported_v2=%d severity_changed=%d\n",
		ids.ReportedV1, ids.ReportedV2, ids.SeverityChanged)
	fmt.Println("init ok")
}

func setupLogging() {
	level := slog.LevelInfo
	if os.Getenv("LEDGER_LOG_LEVEL") == "debug" {
		level = slog.LevelDebug
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})))
}

func fatal(err error) {
	slog.Error("fatal", "err", err)
	os.Exit(1)
}

func usage() {
	fmt.Fprintf(os.Stderr, `ledger %s

usage:
  ledger serve                 run the projector and HTTP API
  ledger produce [flags]       generate synthetic events
  ledger rebuild               blue-green read-model rebuild
  ledger inject <mode>         duplicate|malformed|schema-mismatch
  ledger bench [flags]         run the benchmark and write RESULTS.md
  ledger init                  create topics, schemas and tables
  ledger reset                 truncate projections and reset the pointer (dev/bench)
  ledger version

environment: LEDGER_* (see .env.example)
`, version)
}

func cmdBench(cfg config.Config, args []string) {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	out := fs.String("out", "RESULTS.md", "markdown results path")
	jsonOut := fs.String("json", "results.json", "JSON results path")
	rate := fs.Int("rate", cfg.BenchRate, "reports per minute")
	duration := fs.Duration("duration", cfg.BenchDuration, "run duration")
	dup := fs.Float64("dup", cfg.DuplicateRate, "duplicate injection rate")
	v1 := fs.Float64("v1", cfg.V1Rate, "v1 writer schema rate")
	change := fs.Float64("change", cfg.ChangeRate, "severity-change rate")
	seed := fs.Int64("seed", cfg.Seed, "random seed")
	db := fs.String("db", cfg.BenchDB, "bench database")
	topic := fs.String("topic", cfg.BenchTopic, "bench topic prefix")
	_ = fs.Parse(args)

	cfg.BenchRate = *rate
	cfg.BenchDuration = *duration
	cfg.DuplicateRate = *dup
	cfg.V1Rate = *v1
	cfg.ChangeRate = *change
	cfg.Seed = *seed
	cfg.BenchDB = *db
	cfg.BenchTopic = *topic

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	res, err := bench.Run(ctx, bench.Options{Config: cfg, OutPath: *out, JSONPath: *jsonOut})
	if err != nil {
		fatal(err)
	}
	b, _ := json.MarshalIndent(res, "", "  ")
	fmt.Println(string(b))
}
