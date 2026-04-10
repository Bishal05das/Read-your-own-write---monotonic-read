package db

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Config struct {
	PrimaryDSN  string
	Replica1DSN string
	Replica2DSN string
}

type Store struct {
	Primary  *pgxpool.Pool
	Replicas []Replica
}

type Replica struct {
	Name string
	Pool *pgxpool.Pool
}

type Message struct {
	ID        int64     `json:"id"`
	UserID    string    `json:"user_id"`
	Content   string    `json:"content"`
	CreatedAt time.Time `json:"created_at"`
}

type Guarantee struct {
	UserID      string `json:"user_id"`
	RequiredLSN string `json:"required_lsn"`
	LastSeenLSN string `json:"last_seen_lsn,omitempty"`
}

type ReplicaStatus struct {
	Name        string        `json:"name"`
	InRecovery  bool          `json:"in_recovery"`
	ReplayLSN   string        `json:"replay_lsn"`
	ReplayDelay string        `json:"replay_delay"`
	SafeForRead bool          `json:"safe_for_read"`
	Reason      string        `json:"reason"`
	Delay       time.Duration `json:"-"`
}

func NewStore(ctx context.Context, cfg Config) (*Store, error) {
	primary, err := pgxpool.New(ctx, cfg.PrimaryDSN)
	if err != nil {
		return nil, fmt.Errorf("connect primary: %w", err)
	}

	replica1, err := pgxpool.New(ctx, cfg.Replica1DSN)
	if err != nil {
		primary.Close()
		return nil, fmt.Errorf("connect replica1: %w", err)
	}

	replica2, err := pgxpool.New(ctx, cfg.Replica2DSN)
	if err != nil {
		primary.Close()
		replica1.Close()
		return nil, fmt.Errorf("connect replica2: %w", err)
	}

	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for name, pool := range map[string]*pgxpool.Pool{
		"primary":  primary,
		"replica1": replica1,
		"replica2": replica2,
	} {
		if err := pool.Ping(ctx); err != nil {
			primary.Close()
			replica1.Close()
			replica2.Close()
			return nil, fmt.Errorf("ping %s: %w", name, err)
		}
	}

	return &Store{
		Primary: primary,
		Replicas: []Replica{
			{Name: "replica1", Pool: replica1},
			{Name: "replica2", Pool: replica2},
		},
	}, nil
}

func (s *Store) Close() {
	if s.Primary != nil {
		s.Primary.Close()
	}
	for _, r := range s.Replicas {
		if r.Pool != nil {
			r.Pool.Close()
		}
	}
}

func (s *Store) WriteMessage(ctx context.Context, userID, content string) (Message, string, error) {
	if strings.TrimSpace(userID) == "" || strings.TrimSpace(content) == "" {
		return Message{}, "", errors.New("user_id and content are required")
	}

	tx, err := s.Primary.Begin(ctx)
	if err != nil {
		return Message{}, "", err
	}
	defer tx.Rollback(ctx)

	var msg Message
	err = tx.QueryRow(ctx, `
		INSERT INTO messages (user_id, content)
		VALUES ($1, $2)
		RETURNING id, user_id, content, created_at
	`, userID, content).Scan(&msg.ID, &msg.UserID, &msg.Content, &msg.CreatedAt)
	if err != nil {
		return Message{}, "", err
	}

	var lsn string
	if err := tx.QueryRow(ctx, `SELECT pg_current_wal_lsn()::text`).Scan(&lsn); err != nil {
		return Message{}, "", err
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO user_read_guarantee (user_id, required_lsn, last_seen_lsn, updated_at)
		VALUES ($1, $2::pg_lsn, $2::pg_lsn, now())
		ON CONFLICT (user_id)
		DO UPDATE SET
			required_lsn = EXCLUDED.required_lsn,
			last_seen_lsn = EXCLUDED.last_seen_lsn,
			updated_at = now()
	`, userID, lsn)
	if err != nil {
		return Message{}, "", err
	}

	if err := tx.Commit(ctx); err != nil {
		return Message{}, "", err
	}

	return msg, lsn, nil
}

func (s *Store) GetGuarantee(ctx context.Context, userID string) (Guarantee, error) {
	var g Guarantee
	err := s.Primary.QueryRow(ctx, `
		SELECT user_id, required_lsn::text, COALESCE(last_seen_lsn::text, '')
		FROM user_read_guarantee
		WHERE user_id = $1
	`, userID).Scan(&g.UserID, &g.RequiredLSN, &g.LastSeenLSN)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Guarantee{UserID: userID}, nil
		}
		return Guarantee{}, err
	}
	return g, nil
}

func (s *Store) ListMyMessages(ctx context.Context, userID string) ([]Message, string, []ReplicaStatus, error) {
	g, err := s.GetGuarantee(ctx, userID)  
	if err != nil {
		return nil, "", nil, err
	}

	statuses, chosen, sourcePool, err := s.chooseReplicaForUser(ctx, g)
	if err != nil {
		return nil, "", statuses, err
	}

	rows, err := sourcePool.Query(ctx, `
		SELECT id, user_id, content, created_at
		FROM messages
		WHERE user_id = $1
		ORDER BY id DESC
		LIMIT 20
	`, userID)
	if err != nil {
		return nil, chosen, statuses, err
	}
	defer rows.Close()

	messages, err := collectMessages(rows)
	if err != nil {
		return nil, chosen, statuses, err
	}

	if chosen != "primary" {
		// record monotonic-read progress using replay LSN of chosen replica
		for _, st := range statuses {
			if st.Name == chosen && st.ReplayLSN != "" {
				_, _ = s.Primary.Exec(ctx, `
					UPDATE user_read_guarantee
					SET last_seen_lsn = GREATEST(COALESCE(last_seen_lsn, '0/0'::pg_lsn), $2::pg_lsn),
					    updated_at = now()
					WHERE user_id = $1
				`, userID, st.ReplayLSN)
				break
			}
		}
	}

	return messages, chosen, statuses, nil
}

func (s *Store) ListPublicMessages(ctx context.Context) ([]Message, string, []ReplicaStatus, error) {
	statuses, chosen, pool, err := s.chooseFreshestReplicaOrPrimary(ctx)
	if err != nil {
		return nil, "", statuses, err
	}

	rows, err := pool.Query(ctx, `
		SELECT id, user_id, content, created_at
		FROM messages
		ORDER BY id DESC
		LIMIT 20
	`)
	if err != nil {
		return nil, chosen, statuses, err
	}
	defer rows.Close()

	messages, err := collectMessages(rows)
	if err != nil {
		return nil, chosen, statuses, err
	}

	return messages, chosen, statuses, nil
}

func collectMessages(rows pgx.Rows) ([]Message, error) {
	var messages []Message
	for rows.Next() {
		var m Message
		if err := rows.Scan(&m.ID, &m.UserID, &m.Content, &m.CreatedAt); err != nil {
			return nil, err
		}
		messages = append(messages, m)
	}
	return messages, rows.Err()
}

func (s *Store) chooseReplicaForUser(ctx context.Context, g Guarantee) ([]ReplicaStatus, string, *pgxpool.Pool, error) {
	statuses, err := s.ReplicaStatuses(ctx, g)
	if err != nil {
		return nil, "", nil, err
	}

	for _, st := range statuses {
		if st.SafeForRead {
			for _, r := range s.Replicas {
				if r.Name == st.Name {
					return statuses, st.Name, r.Pool, nil
				}
			}
		}
	}

	return statuses, "primary", s.Primary, nil
}

func (s *Store) chooseFreshestReplicaOrPrimary(ctx context.Context) ([]ReplicaStatus, string, *pgxpool.Pool, error) {
	statuses, err := s.ReplicaStatuses(ctx, Guarantee{})
	if err != nil {
		return nil, "", nil, err
	}

	for _, st := range statuses {
		if st.InRecovery && st.Delay < 10*time.Second {
			for _, r := range s.Replicas {
				if r.Name == st.Name {
					return statuses, st.Name, r.Pool, nil
				}
			}
		}
	}

	return statuses, "primary", s.Primary, nil
}

func (s *Store) ReplicaStatuses(ctx context.Context, g Guarantee) ([]ReplicaStatus, error) {
	statuses := make([]ReplicaStatus, 0, len(s.Replicas))
	for _, r := range s.Replicas {
		var inRecovery bool
		var replayLSN string
		var delayText string
		q := `
			SELECT
				pg_is_in_recovery(),   
				COALESCE(pg_last_wal_replay_lsn()::text, ''),
				COALESCE((now() - pg_last_xact_replay_timestamp())::text, '')
		`
	/*	Field						Meaning
	pg_is_in_recovery()	true → replica, false → leader
	pg_last_wal_replay_lsn()	how far this replica has caught up
	replay delay				how behind in time */

		err := r.Pool.QueryRow(ctx, q).Scan(&inRecovery, &replayLSN, &delayText)
		if err != nil {
			statuses = append(statuses, ReplicaStatus{Name: r.Name, Reason: err.Error()})
			continue
		}

		delay := parsePGInterval(delayText)  //👉 Converts "00:00:05.123" → 5 seconds
		safe := inRecovery && delay < 10*time.Second
		reason := "replica is fresh enough for general reads"

		if g.RequiredLSN != "" && replayLSN != "" {
			var ok bool
			err = r.Pool.QueryRow(ctx, `SELECT pg_last_wal_replay_lsn() >= $1::pg_lsn`, g.RequiredLSN).Scan(&ok)
			if err != nil {
				safe = false
				reason = fmt.Sprintf("failed LSN compare: %v", err)
			} else if !ok {
				safe = false
				reason = "replica has not replayed user required_lsn yet"
			}
		}

		if g.LastSeenLSN != "" && replayLSN != "" {
			var ok bool
			err = r.Pool.QueryRow(ctx, `SELECT pg_last_wal_replay_lsn() >= $1::pg_lsn`, g.LastSeenLSN).Scan(&ok)
			if err != nil {
				safe = false
				reason = fmt.Sprintf("failed monotonic compare: %v", err)
			} else if !ok {
				safe = false
				reason = "replica is behind last_seen_lsn, would break monotonic reads"
			}
		}

		statuses = append(statuses, ReplicaStatus{
			Name:        r.Name,
			InRecovery:  inRecovery,
			ReplayLSN:   replayLSN,
			ReplayDelay: delayText,
			SafeForRead: safe,
			Reason:      reason,
			Delay:       delay,
		})
	}

	sort.Slice(statuses, func(i, j int) bool {
		return statuses[i].Delay < statuses[j].Delay
	})
	return statuses, nil
}

func parsePGInterval(v string) time.Duration {  //👉 Converts "00:00:05.123" → 5 seconds
	if strings.TrimSpace(v) == "" {
		return 0
	}
	parts := strings.Split(v, ":")
	if len(parts) != 3 {
		return 0
	}
	h, _ := time.ParseDuration(parts[0] + "h")
	m, _ := time.ParseDuration(parts[1] + "m")
	secPart := parts[2]
	if !strings.Contains(secPart, ".") {
		secPart += ".0"
	}
	sec, _ := time.ParseDuration(strings.ReplaceAll(secPart, " ", "") + "s")
	return h + m + sec
}
