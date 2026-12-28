package eventlog

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const (
	testBroker = "localhost:9092"
	partitions = 3 // same as deploy/infra/topics.yaml
	// patience only bounds a failing test; passing tests never wait this long.
	patience = 20 * time.Second
)

var bg = context.Background()

// pingBroker runs once, so a missing broker costs one timeout, not one per test.
var pingBroker = sync.OnceValue(func() error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(testBroker))
	if err != nil {
		return err
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(bg, 5*time.Second)
	defer cancel()
	return cl.Ping(ctx)
})

// admin returns a Kafka admin client, or skips the test if there is no broker.
func admin(t *testing.T) *kadm.Client {
	t.Helper()
	if err := pingBroker(); err != nil {
		if os.Getenv("CI") != "" {
			t.Fatalf("kafka not reachable in CI: %v", err)
		}
		t.Skipf("kafka not reachable: %v", err)
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(testBroker))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return kadm.NewClient(cl)
}

// topicName returns an unused topic name. Whatever the test creates under it is
// deleted afterwards.
func topicName(t *testing.T, adm *kadm.Client) string {
	t.Helper()
	name := "pulse-test-" + newInstanceID()
	t.Cleanup(func() { adm.DeleteTopics(bg, name, name+"-ephemeral") })
	return name
}

// newTopic creates an empty durable topic laid out like the deployed one.
func newTopic(t *testing.T) string {
	t.Helper()
	adm := admin(t)
	name := topicName(t, adm)
	if _, err := adm.CreateTopic(bg, partitions, 1, nil, name); err != nil {
		t.Fatalf("create topic: %v", err)
	}
	return name
}

// open returns one instance's handle on the log.
func open(t *testing.T, topic string) *Log {
	t.Helper()
	l, err := New([]string{testBroker}, topic)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.Close)
	return l
}

func flush(t *testing.T, l *Log) {
	t.Helper()
	ctx, cancel := context.WithTimeout(bg, patience)
	defer cancel()
	if err := l.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
}

type record struct {
	room      string
	data      string
	partition int32
	offset    int64
}

type delivery struct {
	record
	span trace.SpanContext
}

// consume starts Consume and returns once the log is ready. Everything replayed
// is then already in the channel; live records follow.
func consume(t *testing.T, l *Log, start map[int32]int64) <-chan delivery {
	t.Helper()
	ctx, cancel := context.WithCancel(bg)
	out := make(chan delivery, 4096)
	done := make(chan error, 1)
	go func() {
		defer close(done)
		done <- l.Consume(ctx, start, func(ctx context.Context, room string, data []byte, p int32, off int64) {
			out <- delivery{record{room, string(data), p, off}, trace.SpanContextFromContext(ctx)}
		})
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("consume: %v", err)
		}
	})
	select {
	case <-l.Ready():
	case err := <-done:
		t.Fatalf("consume ended before it was ready: %v", err)
	case <-time.After(patience):
		t.Fatal("the log never became ready")
	}
	return out
}

func next[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(patience):
		t.Fatal("timed out waiting for a record")
		panic("unreachable")
	}
}

func take[T any](t *testing.T, ch <-chan T, n int) []T {
	t.Helper()
	out := make([]T, n)
	for i := range out {
		out[i] = next(t, ch)
	}
	return out
}

// publishRounds publishes 0..n-1 to each of eight rooms, which are enough to
// land on every partition, and returns the number of records.
func publishRounds(t *testing.T, l *Log, n int) int {
	t.Helper()
	const rooms = 8
	for i := range n {
		for r := range rooms {
			l.Publish(bg, fmt.Sprintf("room-%d", r), []byte(strconv.Itoa(i)))
		}
	}
	flush(t, l)
	return n * rooms
}

func TestReplayDeliversTheWholeLogInOrderBeforeReady(t *testing.T) {
	t.Parallel()
	topic := newTopic(t)
	w := open(t, topic)
	total := publishRounds(t, w, 50)

	recs := consume(t, open(t, topic), nil)
	if len(recs) != total {
		t.Fatalf("%d records delivered when the log became ready, want %d", len(recs), total)
	}

	nextValue := map[string]int{}   // room -> value expected next
	home := map[string]int32{}      // room -> its partition
	nextOffset := map[int32]int64{} // partition -> offset expected next
	for _, r := range take(t, recs, total) {
		if r.data != strconv.Itoa(nextValue[r.room]) {
			t.Fatalf("%s: got event %s, want %d", r.room, r.data, nextValue[r.room])
		}
		nextValue[r.room]++
		if p, seen := home[r.room]; seen && p != r.partition {
			t.Fatalf("%s moved from partition %d to %d", r.room, p, r.partition)
		}
		home[r.room] = r.partition
		if r.offset != nextOffset[r.partition] {
			t.Fatalf("partition %d: got offset %d, want %d", r.partition, r.offset, nextOffset[r.partition])
		}
		nextOffset[r.partition]++
	}
	if len(nextOffset) != partitions {
		t.Fatalf("rooms used %d partitions, want %d", len(nextOffset), partitions)
	}

	// The same consumer carries on with live records.
	w.Publish(bg, "room-0", []byte("live"))
	if r := next(t, recs); r.data != "live" || r.offset != nextOffset[r.partition] {
		t.Fatalf("after replay got %+v", r)
	}
}

func TestConsumeResumesJustAfterTheCheckpoint(t *testing.T) {
	t.Parallel()
	topic := newTopic(t)
	w := open(t, topic)
	total := publishRounds(t, w, 20)
	all := take(t, consume(t, open(t, topic), nil), total)

	ends := map[int32]int64{} // last offset in each partition
	for _, r := range all {
		ends[r.partition] = r.offset
	}

	// Partition 0 stopped halfway, partition 1 is up to date, and partition 2
	// has no checkpoint, so it is read from the beginning.
	start := map[int32]int64{0: ends[0] / 2, 1: ends[1]}
	want := int(ends[0]-start[0]) + int(ends[2]+1)
	recs := consume(t, open(t, topic), start)
	if len(recs) != want {
		t.Fatalf("replayed %d records, want %d", len(recs), want)
	}
	expect := map[int32]int64{0: start[0] + 1, 2: 0}
	for _, r := range take(t, recs, want) {
		if off, ok := expect[r.partition]; !ok || r.offset != off {
			t.Fatalf("partition %d: got offset %d, want %d", r.partition, r.offset, off)
		}
		expect[r.partition]++
	}

	// With nothing to replay the log is ready at once, and the first record
	// delivered is a new one.
	recs = consume(t, open(t, topic), ends)
	if len(recs) != 0 {
		t.Fatalf("replayed %d records from an up-to-date checkpoint", len(recs))
	}
	w.Publish(bg, "room-0", []byte("new"))
	if r := next(t, recs); r.data != "new" || r.offset != ends[r.partition]+1 {
		t.Fatalf("after an up-to-date checkpoint got %+v", r)
	}
}

func TestConsumeFailsWithoutAUsableLog(t *testing.T) {
	t.Parallel()
	adm := admin(t)

	fails := func(t *testing.T, topic string, start map[int32]int64) error {
		t.Helper()
		l := open(t, topic)
		ctx, cancel := context.WithTimeout(bg, patience)
		defer cancel()
		err := l.Consume(ctx, start, func(context.Context, string, []byte, int32, int64) {
			t.Error("a record was delivered")
		})
		if err == nil {
			t.Fatal("Consume did not report an error")
		}
		select {
		case <-l.Ready():
			t.Fatal("the log became ready")
		default:
		}
		return err
	}

	t.Run("checkpoint ahead of the log", func(t *testing.T) {
		topic := newTopic(t) // empty, as if it had been recreated
		err := fails(t, topic, map[int32]int64{1: 41})
		if !strings.Contains(err.Error(), "partition 1: checkpoint is at offset 41 but the log ends at 0") {
			t.Fatalf("unhelpful error: %v", err)
		}
	})

	t.Run("missing topic", func(t *testing.T) {
		topic := topicName(t, adm)
		fails(t, topic, nil)
		// Creating it silently would give it the wrong partitions and retention.
		topics, err := adm.ListTopics(bg)
		if err != nil {
			t.Fatal(err)
		}
		if topics.Has(topic) {
			t.Fatal("the durable topic was created on the fly")
		}
	})
}

func TestEveryInstanceSeesTheSameOrder(t *testing.T) {
	t.Parallel()
	topic := newTopic(t)
	a, b := open(t, topic), open(t, topic)
	recsA, recsB := consume(t, a, nil), consume(t, b, nil)

	// Both instances write to one room at the same time.
	const each = 100
	var wg sync.WaitGroup
	for name, l := range map[string]*Log{"a": a, "b": b} {
		wg.Go(func() {
			for i := range each {
				l.Publish(bg, "shared", []byte(fmt.Sprintf("%s%d", name, i)))
			}
		})
	}
	wg.Wait()

	gotA, gotB := take(t, recsA, 2*each), take(t, recsB, 2*each)
	same := func(x, y delivery) bool { return x.record == y.record }
	if !slices.EqualFunc(gotA, gotB, same) {
		t.Fatalf("instances disagree:\na: %v\nb: %v", gotA, gotB)
	}
	seen := map[string]bool{}
	for _, r := range gotA {
		seen[r.data] = true
	}
	if len(seen) != 2*each {
		t.Fatalf("got %d distinct events, want %d", len(seen), 2*each)
	}
}

func TestStrokesReachOnlyOtherInstancesAndAreNotReplayed(t *testing.T) {
	t.Parallel()
	topic := newTopic(t)

	strokes := func(l *Log) <-chan string {
		ctx, cancel := context.WithCancel(bg)
		out := make(chan string, 4096)
		done := make(chan error, 1)
		go func() {
			done <- l.ConsumeEphemeral(ctx, func(_ string, data []byte) { out <- string(data) })
		}()
		t.Cleanup(func() {
			cancel()
			if err := <-done; err != nil {
				t.Errorf("consume strokes: %v", err)
			}
		})
		return out
	}
	// connect sends probes until one arrives, which proves that the receiver has
	// started: a stroke sent before that is lost by design.
	connect := func(from *Log, to <-chan string, probe string) {
		t.Helper()
		for deadline := time.Now().Add(patience); time.Now().Before(deadline); {
			from.PublishEphemeral("r1", []byte(probe))
			select {
			case got := <-to:
				if got != probe {
					t.Fatalf("first stroke was %q, want %q", got, probe)
				}
				return
			case <-time.After(100 * time.Millisecond):
			}
		}
		t.Fatalf("no %s stroke arrived", probe)
	}
	nextStroke := func(ch <-chan string) string {
		t.Helper()
		for {
			if s := next(t, ch); !strings.HasPrefix(s, "probe") {
				return s
			}
		}
	}

	a, b := open(t, topic), open(t, topic)
	toA, toB := strokes(a), strokes(b)
	connect(b, toA, "probe-b")
	connect(a, toB, "probe-a")

	// One room is one partition, so these arrive in this order. An instance that
	// received its own stroke would see it before the other's later one.
	for _, s := range []struct {
		l    *Log
		data string
	}{{a, "a1"}, {b, "b1"}, {a, "a2"}, {b, "b2"}} {
		s.l.PublishEphemeral("r1", []byte(s.data))
		flush(t, s.l)
	}
	for _, want := range []string{"b1", "b2"} {
		if got := nextStroke(toA); got != want {
			t.Fatalf("instance a got %q, want %q", got, want)
		}
	}
	for _, want := range []string{"a1", "a2"} {
		if got := nextStroke(toB); got != want {
			t.Fatalf("instance b got %q, want %q", got, want)
		}
	}

	// connect fails if an instance that starts now is sent any earlier stroke.
	connect(a, strokes(open(t, topic)), "probe-late")
}

func TestNewSetsUpTheStrokeTopicOnce(t *testing.T) {
	t.Parallel()
	adm := admin(t)
	topic := newTopic(t)
	open(t, topic)
	open(t, topic) // every instance after the first finds the topic already there

	configs, err := adm.DescribeTopicConfigs(bg, topic+"-ephemeral")
	if err != nil {
		t.Fatal(err)
	}
	rc, err := configs.On(topic+"-ephemeral", nil)
	if err != nil || rc.Err != nil {
		t.Fatalf("describe stroke topic: %v, %v", err, rc.Err)
	}
	for _, c := range rc.Configs {
		if c.Key == "retention.ms" {
			if c.MaybeValue() != "60000" {
				t.Fatalf("retention.ms = %s, want 60000", c.MaybeValue())
			}
			return
		}
	}
	t.Fatal("the stroke topic has no retention.ms")
}

// Not parallel: it replaces the global tracer.
func TestTraceContextCrossesTheLogOnlyWhenLive(t *testing.T) {
	topic := newTopic(t)
	tp := sdktrace.NewTracerProvider()
	oldTP, oldProp := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(oldTP)
		otel.SetTextMapPropagator(oldProp)
		tp.Shutdown(bg)
	})
	w := open(t, topic)
	publish := func(data string) trace.TraceID {
		ctx, span := tp.Tracer("test").Start(bg, data)
		defer span.End()
		w.Publish(ctx, "r1", []byte(data))
		flush(t, w)
		return span.SpanContext().TraceID()
	}

	publish("old")
	recs := consume(t, open(t, topic), nil)
	if r := next(t, recs); r.data != "old" || r.span.IsValid() {
		t.Fatalf("replayed record %q carries trace %s, want none", r.data, r.span.TraceID())
	}

	want := publish("live")
	if r := next(t, recs); r.data != "live" || r.span.TraceID() != want || !r.span.IsRemote() {
		t.Fatalf("live record %q carries trace %s, want %s", r.data, r.span.TraceID(), want)
	}
}
