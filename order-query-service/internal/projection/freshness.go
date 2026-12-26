package projection

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

var ErrFreshnessUnavailable = errors.New("Order Query freshness unavailable")

type proof struct {
	startedAt time.Time
	heartbeat int64
	source    uuid.UUID
}

// Freshness attests to the entire projection, including the Command outbox.
type Freshness struct {
	primary  *Store
	standby  *Store
	command  string
	token    string
	http     *http.Client
	broker   *kgo.Client
	boundary Boundary
	current  atomic.Pointer[proof]
}

func NewFreshness(primary *Store, reader *pgxpool.Pool, command, token string, broker *kgo.Client, boundary Boundary) (*Freshness, error) {
	target, err := url.Parse(command)
	if err != nil || target.Hostname() == "" || target.User != nil ||
		(target.Scheme != "http" && target.Scheme != "https") || (target.Path != "" && target.Path != "/") ||
		target.RawQuery != "" || target.Fragment != "" || target.Opaque != "" ||
		token == "" || strings.ContainsAny(token, " \t\r\n") || len(boundary) == 0 {
		return nil, errors.New("Order Query freshness requires a fixed Command URL, token and snapshot boundary")
	}
	target.Path = "/internal/order-query/publication"
	f := &Freshness{primary: primary, command: target.String(), token: token, broker: broker, boundary: boundary,
		http: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	if reader != nil {
		if reader.Config().ConnConfig.User == primary.pool.Config().ConnConfig.User {
			return nil, errors.New("Order Query standby requires separate read-only credentials")
		}
		f.standby = New(reader)
	}
	return f, nil
}

func validProof(at, now time.Time) bool {
	age := now.Sub(at)
	return !at.IsZero() && age >= 0 && age <= 2*time.Second
}

func (f *Freshness) Run(ctx context.Context) {
	ticker := time.NewTicker(400 * time.Millisecond)
	defer ticker.Stop()
	for {
		work, cancel := context.WithTimeout(ctx, 600*time.Millisecond)
		p, err := f.probe(work)
		cancel()
		if err != nil {
			f.current.Store(nil)
		} else {
			f.current.Store(p)
		}
		select {
		case <-ctx.Done():
			f.current.Store(nil)
			return
		case <-ticker.C:
		}
	}
}

func (f *Freshness) probe(ctx context.Context) (*proof, error) {
	p := &proof{startedAt: time.Now()}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, f.command, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+f.token)
	resp, err := f.http.Do(req)
	if err != nil {
		return nil, err
	}
	err = resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusNoContent {
		return nil, ErrFreshnessUnavailable
	}
	if err := f.checkBroker(ctx); err != nil {
		return nil, err
	}
	if !f.primary.complete(ctx) {
		return nil, ErrFreshnessUnavailable
	}
	if f.standby != nil {
		conn, err := dbpool.Acquire(ctx, f.primary.pool)
		if err != nil {
			return nil, err
		}
		defer conn.Release()
		err = conn.QueryRow(ctx, `UPDATE order_query_heartbeat SET revision=revision+1,
			timeline=order_query_timeline(),wal_position=pg_current_wal_insert_lsn(),written_at=clock_timestamp()
			WHERE singleton
			RETURNING source,revision`).Scan(&p.source, &p.heartbeat)
		if err != nil {
			return nil, err
		}
	}
	return p, nil
}

func (f *Freshness) checkBroker(ctx context.Context) error {
	topic := events.OrderTopic
	metadata := kmsg.NewPtrMetadataRequest()
	metadata.Topics = []kmsg.MetadataRequestTopic{{Topic: &topic}}
	described, err := metadata.RequestWith(ctx, f.broker)
	if err != nil || len(described.Topics) != 1 || described.Topics[0].ErrorCode != 0 ||
		len(described.Topics[0].Partitions) != len(f.boundary) {
		return ErrFreshnessUnavailable
	}
	latest := kmsg.NewPtrListOffsetsRequest()
	partitions := kmsg.ListOffsetsRequestTopic{Topic: topic}
	fetch := kmsg.NewPtrOffsetFetchRequest()
	group := kmsg.OffsetFetchRequestGroup{Group: Group}
	offsets := kmsg.OffsetFetchRequestGroupTopic{Topic: topic}
	for _, entry := range described.Topics[0].Partitions {
		if _, ok := f.boundary[entry.Partition]; !ok || entry.ErrorCode != 0 {
			return ErrFreshnessUnavailable
		}
		partitions.Partitions = append(partitions.Partitions, kmsg.ListOffsetsRequestTopicPartition{
			Partition: entry.Partition, Timestamp: -1, CurrentLeaderEpoch: entry.LeaderEpoch,
		})
		offsets.Partitions = append(offsets.Partitions, entry.Partition)
	}
	latest.Topics = []kmsg.ListOffsetsRequestTopic{partitions}
	ends := make(Boundary)
	for _, shard := range f.broker.RequestSharded(ctx, latest) {
		if shard.Err != nil {
			return shard.Err
		}
		for _, offsetTopic := range shard.Resp.(*kmsg.ListOffsetsResponse).Topics {
			for _, entry := range offsetTopic.Partitions {
				if entry.ErrorCode != 0 || entry.Offset < f.boundary[entry.Partition] {
					return ErrFreshnessUnavailable
				}
				ends[entry.Partition] = entry.Offset
			}
		}
	}
	group.Topics = []kmsg.OffsetFetchRequestGroupTopic{offsets}
	fetch.Groups = []kmsg.OffsetFetchRequestGroup{group}
	committed, err := fetch.RequestWith(ctx, f.broker)
	if err != nil || len(ends) != len(f.boundary) || len(committed.Groups) != 1 ||
		committed.Groups[0].ErrorCode != 0 || len(committed.Groups[0].Topics) != 1 {
		return ErrFreshnessUnavailable
	}
	positions := committed.Groups[0].Topics[0].Partitions
	if len(positions) != len(ends) {
		return ErrFreshnessUnavailable
	}
	for _, position := range positions {
		end, ok := ends[position.Partition]
		offset := position.Offset
		if offset == -1 {
			offset = f.boundary[position.Partition]
		}
		if !ok || position.ErrorCode != 0 || offset < end {
			return ErrFreshnessUnavailable
		}
	}
	return nil
}

func (s *Store) complete(ctx context.Context) bool {
	conn, err := dbpool.Acquire(ctx, s.pool)
	if err != nil {
		return false
	}
	defer conn.Release()
	var complete bool
	err = conn.QueryRow(ctx, `SELECT (SELECT order_id FROM order_views WHERE seen_version>version ORDER BY order_id LIMIT 1) IS NULL
		AND NOT EXISTS(SELECT 1 FROM order_view_diagnostics WHERE resolved_at IS NULL)`).Scan(&complete)
	return err == nil && complete
}

// Read uses the read-only standby if the same heartbeat and projection are
// visible there. A missing proof fails closed so the caller can use Command.
func (f *Freshness) Read(ctx context.Context, read func(context.Context, *Store) (any, error)) (any, bool, error) {
	p := f.current.Load()
	if p == nil || !validProof(p.startedAt, time.Now()) {
		return nil, false, ErrFreshnessUnavailable
	}
	if f.standby != nil {
		probe, cancel := context.WithTimeout(ctx, 75*time.Millisecond)
		if f.standby.replayed(probe, p) && f.standby.complete(probe) {
			value, err := read(probe, f.standby)
			if err == nil && f.current.Load() != nil && validProof(p.startedAt, time.Now()) {
				cancel()
				return value, true, nil
			}
		}
		cancel()
	}
	if !f.primary.complete(ctx) {
		return nil, false, ErrFreshnessUnavailable
	}
	value, err := read(ctx, f.primary)
	if f.current.Load() == nil || !validProof(p.startedAt, time.Now()) {
		return nil, false, ErrFreshnessUnavailable
	}
	return value, false, err
}

func (s *Store) replayed(ctx context.Context, p *proof) bool {
	conn, err := dbpool.Acquire(ctx, s.pool)
	if err != nil {
		return false
	}
	defer conn.Release()
	var caughtUp bool
	err = conn.QueryRow(ctx, "SELECT order_query_replayed($1,$2)", p.source, p.heartbeat).Scan(&caughtUp)
	return err == nil && caughtUp
}
