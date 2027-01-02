// Package store holds every statement that Vör sends to rqlite.
package store

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/vor/internal/domain"
)

// ReceiptKeys are the keys of Vör's receipts (vor_receipt_key).
type ReceiptKeys struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock
}

// Add writes the keys of an epoch, all or none. Where the epoch has its keys already, nothing changes.
func (s *ReceiptKeys) Add(ctx context.Context, keys ...domain.ReceiptKey) error {
	now := s.Clock.Now().UnixMilli()
	var stmts []rq.Stmt
	for _, k := range keys {
		stmts = append(stmts, rq.Stmt{SQL: "INSERT INTO vor_receipt_key (epoch, alg, key_id, public_key, sealed_private, from_block," +
			" tenant_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (tenant_id, epoch, alg) DO NOTHING",
			Args: []any{k.Epoch, k.Alg, k.KeyID, base64.StdEncoding.EncodeToString(k.PublicKey), k.SealedPrivate, k.FromBlock,
				s.Tenant, now, now}})
	}
	_, err := s.DB.Exec(ctx, stmts...)
	return err
}

// All gives the keys of every epoch, the oldest first. A public key that is not the one of its id is an error.
func (s *ReceiptKeys) All(ctx context.Context) ([]domain.ReceiptKey, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT epoch, alg, key_id, public_key, sealed_private, from_block" +
		" FROM vor_receipt_key WHERE tenant_id = ? ORDER BY epoch, alg", Args: []any{s.Tenant}})
	if err != nil {
		return nil, err
	}
	out := []domain.ReceiptKey{}
	for rows.Next() {
		var k domain.ReceiptKey
		var public string
		if err := rows.Scan(&k.Epoch, &k.Alg, &k.KeyID, &public, &k.SealedPrivate, &k.FromBlock); err != nil {
			return nil, err
		}
		if k.PublicKey, err = base64.StdEncoding.DecodeString(public); err != nil {
			return nil, errors.New("store: a public key of a receipt is not base64")
		}
		if key, err := record.NewPublicKey(k.Alg, k.PublicKey); err != nil || key.ID() != k.KeyID {
			return nil, fmt.Errorf("store: the public key %s of epoch %d is not the one of its id", k.Alg, k.Epoch)
		}
		out = append(out, k)
	}
	return out, nil
}

// Begun notes the first block of an epoch at its keys. What was noted once stays.
func (s *ReceiptKeys) Begun(ctx context.Context, epoch, n int64) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE vor_receipt_key SET from_block = ?, updated_at = ? WHERE tenant_id = ? AND epoch = ? AND from_block = 0",
		Args: []any{n, s.Clock.Now().UnixMilli(), s.Tenant, epoch}})
	return err
}
