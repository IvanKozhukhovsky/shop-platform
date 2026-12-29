package inventory

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"

	"shop-platform/internal/common/idempotency"
	"shop-platform/internal/common/scope"
)

var (
	errScope               = errors.New("inventory scope not available")
	ErrStockNotFound       = errors.New("stock not found")
	ErrReservationNotFound = errors.New("reservation not found")
	ErrInsufficientStock   = errors.New("insufficient stock")
	ErrInvalidQuantity     = errors.New("invalid order, product or quantity")
	ErrRequestConflict     = errors.New("request does not match previous operation")
	ErrOrderReleased       = errors.New("reservation already released")
	errConfirmedStock      = errors.New("insufficient stock for confirmed order")
)

type reservationSource string

const (
	manualReservation reservationSource = "manual"
	ordersReservation reservationSource = "orders"
)

type Repository struct {
	db    *pgxpool.Pool
	pairs []scope.Pair
}

func NewRepository(db *pgxpool.Pool, log *zap.Logger) *Repository {
	return NewScopedRepository(db, log, []scope.Pair{{}})
}

func NewScopedRepository(db *pgxpool.Pool, _ *zap.Logger, pairs []scope.Pair) *Repository {
	return &Repository{db: db, pairs: slices.Clone(pairs)}
}

// A previously shared warehouse cannot be attributed to a store at startup.
// This includes old events that carried store IDs before stock was partitioned.
func (r *Repository) ValidateScopes(ctx context.Context) error {
	if len(r.pairs) == 0 {
		return errScope
	}
	for _, p := range r.pairs {
		if !p.Valid() && (p != (scope.Pair{}) || len(r.pairs) != 1) {
			return errScope
		}
	}
	if r.pairs[0] == (scope.Pair{}) {
		var mixed bool
		if err := r.db.QueryRow(ctx, `SELECT EXISTS (SELECT FROM inventory.outbox WHERE (payload->'data') ?| ARRAY['application_id','shop_id'])`).Scan(&mixed); err != nil {
			return err
		}
		if mixed {
			return errScope
		}
	}
	rows, err := r.db.Query(ctx, `SELECT application_id,shop_id FROM inventory.stocks
		UNION SELECT application_id,shop_id FROM inventory.reservation_orders
		UNION SELECT application_id,shop_id FROM inventory.reservations
		UNION SELECT application_id,shop_id FROM inventory.idempotency_keys
		UNION SELECT application_id,shop_id FROM inventory.outbox`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var p scope.Pair
		if err := rows.Scan(&p.ApplicationID, &p.ShopID); err != nil {
			return err
		}
		if !slices.Contains(r.pairs, p) {
			return errScope
		}
	}
	return rows.Err()
}

func (r *Repository) GetStock(ctx context.Context, productID uuid.UUID) (*Stock, error) {
	p := scope.FromContext(ctx)
	if !slices.Contains(r.pairs, p) {
		return nil, errScope
	}
	var stock Stock
	err := r.db.QueryRow(ctx,
		`SELECT product_id, qty, updated_at FROM inventory.stocks WHERE product_id = $1 AND application_id=$2 AND shop_id=$3`, productID, p.ApplicationID, p.ShopID,
	).Scan(&stock.ProductID, &stock.Qty, &stock.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrStockNotFound
	}
	return &stock, err
}

// The key, stock change, response and event commit together. A concurrent
// caller waits on the unique key and replays only a matching request.
func (r *Repository) mutate(ctx context.Context, key string, request, response any, fn func(pgx.Tx) error) error {
	p := scope.FromContext(ctx)
	if !slices.Contains(r.pairs, p) {
		return errScope
	}
	var rejection error
	err := pgx.BeginFunc(ctx, r.db, func(tx pgx.Tx) error {
		hash := idempotency.HashKey(key)
		if key != "" {
			data, err := json.Marshal(request)
			if err != nil {
				return err
			}
			reqHash := idempotency.HashKey(string(data))
			tag, err := tx.Exec(ctx, `
				INSERT INTO inventory.idempotency_keys (key, key_hash, request_hash, expires_at,application_id,shop_id)
				VALUES ($1, $2, $3, NOW() + interval '24 hours',$4,$5)
				ON CONFLICT (application_id,shop_id,key_hash) DO UPDATE SET request_hash = EXCLUDED.request_hash,
				    created_at = NOW(), expires_at = EXCLUDED.expires_at, response = NULL, status = 'processing'
				WHERE idempotency_keys.expires_at <= NOW()`, key, hash, reqHash, p.ApplicationID, p.ShopID)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				var storedHash, status string
				var cached []byte
				if err := tx.QueryRow(ctx, `
					SELECT COALESCE(request_hash, ''), status, response FROM inventory.idempotency_keys
					WHERE key_hash = $1 AND application_id=$2 AND shop_id=$3`, hash, p.ApplicationID, p.ShopID).Scan(&storedHash, &status, &cached); err != nil {
					return err
				}
				if storedHash != reqHash || status == "processing" {
					return ErrRequestConflict
				}
				if status == "failed" {
					rejection = ErrInsufficientStock
					return nil
				}
				return json.Unmarshal(cached, response)
			}
		}

		status := "completed"
		if err := fn(tx); err != nil {
			if !errors.Is(err, ErrInsufficientStock) {
				return err
			}
			// A rejected reservation is a durable decision, including for retries.
			rejection, status = err, "failed"
		}
		if key == "" {
			return nil
		}
		data, err := json.Marshal(response)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE inventory.idempotency_keys SET response = $1, status = $2 WHERE key_hash = $3 AND application_id=$4 AND shop_id=$5`,
			data, status, hash, p.ApplicationID, p.ShopID)
		return err
	})
	if err != nil {
		return err
	}
	return rejection
}

func (r *Repository) AdjustStock(ctx context.Context, req *AdjustStockRequest, key, traceID string) (*AdjustStockResponse, error) {
	p := scope.FromContext(ctx)
	var response AdjustStockResponse
	err := r.mutate(ctx, key, req, &response, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `
			INSERT INTO inventory.stocks (product_id, qty,application_id,shop_id) VALUES ($1, GREATEST(0, $2),$3,$4)
			ON CONFLICT (application_id,shop_id,product_id) DO UPDATE
			SET qty = GREATEST(0, stocks.qty + $2), updated_at = NOW()
			RETURNING product_id, qty`, req.ProductID, req.Delta, p.ApplicationID, p.ShopID).Scan(&response.ProductID, &response.Qty)
		if err != nil {
			return err
		}
		return enqueue(ctx, tx, req.ProductID, "inventory.adjusted", traceID, map[string]any{
			"product_id": req.ProductID, "delta": req.Delta, "qty": response.Qty,
		})
	})
	if err != nil {
		return nil, err
	}
	return &response, nil
}

// Aggregate repeated products before checking availability. All transactions
// lock stocks in the same order, including orders with reversed input lines.
func normalizeItems(items []ReservationItemRequest) ([]ReservationItemRequest, error) {
	if len(items) == 0 {
		return nil, ErrInvalidQuantity
	}
	quantities := make(map[uuid.UUID]int, len(items))
	for _, item := range items {
		if item.ProductID == uuid.Nil || item.Qty <= 0 || item.Qty > math.MaxInt32-quantities[item.ProductID] {
			return nil, ErrInvalidQuantity
		}
		quantities[item.ProductID] += item.Qty
	}
	result := make([]ReservationItemRequest, 0, len(quantities))
	for id, qty := range quantities {
		result = append(result, ReservationItemRequest{ProductID: id, Qty: qty})
	}
	slices.SortFunc(result, func(a, b ReservationItemRequest) int {
		return bytes.Compare(a.ProductID[:], b.ProductID[:])
	})
	return result, nil
}

func (r *Repository) reserveStock(ctx context.Context, source reservationSource, req *CreateReservationRequest, key, traceID string) ([]*ReservationResponse, error) {
	if req.OrderID == uuid.Nil {
		return nil, ErrInvalidQuantity
	}
	items, err := normalizeItems(req.Items)
	if err != nil {
		return nil, err
	}
	p := scope.FromContext(ctx)
	orderID := req.OrderID
	var reservations []*ReservationResponse
	err = r.mutate(ctx, key, CreateReservationRequest{OrderID: orderID, Items: items}, &reservations, func(tx pgx.Tx) error {
		// A confirmation received during a replay can precede the basket.
		// Complete that decision under the same lock used for normal creation.
		var decision string
		err := tx.QueryRow(ctx, `
			INSERT INTO inventory.reservation_orders (order_id, source, items, outcome,application_id,shop_id) VALUES ($1, $2, $3, 'reserved',$4,$5)
			ON CONFLICT (application_id,shop_id,order_id,source) DO UPDATE
			SET outcome='committed', items=EXCLUDED.items WHERE reservation_orders.outcome='awaiting_items'
			RETURNING outcome`, orderID, source, items, p.ApplicationID, p.ShopID).Scan(&decision)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if errors.Is(err, pgx.ErrNoRows) {
			var outcome string
			var matches bool
			err := tx.QueryRow(ctx, `SELECT outcome, items = $3 FROM inventory.reservation_orders
				WHERE order_id = $1 AND source = $2 AND application_id=$4 AND shop_id=$5 FOR UPDATE`, orderID, source, items, p.ApplicationID, p.ShopID).Scan(&outcome, &matches)
			if err != nil {
				return err
			}
			switch {
			case outcome == "released":
				return ErrOrderReleased
			case !matches:
				return ErrRequestConflict
			case outcome == "insufficient":
				return ErrInsufficientStock
			}
			rows, err := tx.Query(ctx, `SELECT id, order_id, product_id, qty, status, created_at, updated_at
				FROM inventory.reservations WHERE order_id = $1 AND source = $2 AND application_id=$3 AND shop_id=$4 ORDER BY product_id, id`, orderID, source, p.ApplicationID, p.ShopID)
			if err != nil {
				return err
			}
			reservations, err = pgx.CollectRows(rows, pgx.RowToAddrOfStructByPos[ReservationResponse])
			return err
		}

		// Lock and verify every line before writing any stock changes. A rejected
		// order commits just the negative decision and its event.
		for _, item := range items {
			var available int
			err := tx.QueryRow(ctx, `SELECT qty FROM inventory.stocks WHERE product_id = $1 AND application_id=$2 AND shop_id=$3 FOR UPDATE`,
				item.ProductID, p.ApplicationID, p.ShopID).Scan(&available)
			if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
			if available < item.Qty {
				if decision == string(ReservationStatusCommitted) {
					// A paid sale cannot be rejected as a new reservation. Leave
					// the early confirmation intact and retry after stock repair.
					return errConfirmedStock
				}
				if _, err := tx.Exec(ctx, `UPDATE inventory.reservation_orders SET outcome = 'insufficient' WHERE order_id = $1 AND source = $2 AND application_id=$3 AND shop_id=$4`, orderID, source, p.ApplicationID, p.ShopID); err != nil {
					return err
				}
				if source != ordersReservation {
					return ErrInsufficientStock
				}
				if err := enqueue(ctx, tx, orderID, "inventory.insufficient", traceID, map[string]any{
					"order_id": orderID, "items": items, "reason": "insufficient_stock",
				}); err != nil {
					return err
				}
				return ErrInsufficientStock
			}
		}

		payload := make([]map[string]any, 0, len(items))
		for _, item := range items {
			if _, err := tx.Exec(ctx, `UPDATE inventory.stocks SET qty = qty - $1, updated_at = NOW() WHERE product_id = $2 AND application_id=$3 AND shop_id=$4`,
				item.Qty, item.ProductID, p.ApplicationID, p.ShopID); err != nil {
				return err
			}
			reservation := &ReservationResponse{OrderID: orderID, ProductID: item.ProductID, Qty: item.Qty, Status: decision}
			err := tx.QueryRow(ctx, `
				INSERT INTO inventory.reservations (order_id, product_id, qty, status, source,application_id,shop_id) VALUES ($1, $2, $3, $4, $5,$6,$7)
				RETURNING id, created_at, updated_at`, orderID, item.ProductID, item.Qty, reservation.Status, source, p.ApplicationID, p.ShopID,
			).Scan(&reservation.ID, &reservation.CreatedAt, &reservation.UpdatedAt)
			if err != nil {
				return err
			}
			reservations = append(reservations, reservation)
			payload = append(payload, map[string]any{
				"reservation_id": reservation.ID, "product_id": item.ProductID, "qty": item.Qty,
			})
		}
		if source != ordersReservation {
			return nil
		}
		if decision == string(ReservationStatusCommitted) {
			return enqueueCommitted(ctx, tx, orderID, traceID)
		}
		return enqueue(ctx, tx, orderID, "inventory.reserved", traceID, map[string]any{
			"order_id": orderID, "reservations": payload,
		})
	})
	if err != nil {
		return nil, err
	}
	return reservations, nil
}

func enqueueCommitted(ctx context.Context, tx pgx.Tx, orderID uuid.UUID, traceID string) error {
	return enqueue(ctx, tx, orderID, "inventory.committed", traceID, map[string]any{
		"order_id": orderID, "source_event": "order.confirmed",
	})
}

func (r *Repository) commitOrder(ctx context.Context, orderID uuid.UUID, traceID string) error {
	p := scope.FromContext(ctx)
	if !p.Valid() || !slices.Contains(r.pairs, p) {
		return errScope
	}
	return pgx.BeginFunc(ctx, r.db, func(tx pgx.Tx) error {
		var outcome string
		err := tx.QueryRow(ctx, `
			INSERT INTO inventory.reservation_orders (order_id,source,items,outcome,application_id,shop_id)
			VALUES ($1,'orders','[]','awaiting_items',$2,$3)
			ON CONFLICT (application_id,shop_id,order_id,source) DO UPDATE
			SET outcome='committed' WHERE reservation_orders.outcome='reserved'
			RETURNING outcome`, orderID, p.ApplicationID, p.ShopID).Scan(&outcome)
		if errors.Is(err, pgx.ErrNoRows) || outcome == "awaiting_items" {
			return nil
		}
		if err != nil {
			return err
		}
		// Availability was already reduced by order.created.
		tag, err := tx.Exec(ctx, `UPDATE inventory.reservations SET status='committed',updated_at=now()
			WHERE order_id=$1 AND application_id=$2 AND shop_id=$3 AND source='orders' AND status='reserved'`,
			orderID, p.ApplicationID, p.ShopID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return ErrReservationNotFound
		}
		return enqueueCommitted(ctx, tx, orderID, traceID)
	})
}

// Only rows transitioned by this transaction can put units back into stock.
func release(ctx context.Context, tx pgx.Tx, source reservationSource, orderID uuid.UUID, id *uuid.UUID) error {
	p := scope.FromContext(ctx)
	_, err := tx.Exec(ctx, `
		WITH released AS (
			UPDATE inventory.reservations SET status = 'released', updated_at = NOW(), released_at = NOW()
			WHERE order_id = $1 AND source = $2 AND application_id=$4 AND shop_id=$5 AND ($3::uuid IS NULL OR id = $3) AND status IN ('reserved','committed')
			RETURNING product_id, qty
		), totals AS (
			SELECT product_id, SUM(qty) AS qty FROM released GROUP BY product_id
		), locked AS (
			SELECT s.product_id, t.qty FROM inventory.stocks s JOIN totals t USING (product_id)
			WHERE s.application_id=$4 AND s.shop_id=$5 ORDER BY s.product_id FOR UPDATE OF s
		)
		UPDATE inventory.stocks s SET qty = s.qty + locked.qty, updated_at = NOW()
		FROM locked WHERE s.product_id = locked.product_id AND s.application_id=$4 AND s.shop_id=$5`, orderID, source, id, p.ApplicationID, p.ShopID)
	return err
}

func (r *Repository) ReleaseReservation(ctx context.Context, id uuid.UUID, traceID string) error {
	p := scope.FromContext(ctx)
	if !slices.Contains(r.pairs, p) {
		return errScope
	}
	return pgx.BeginFunc(ctx, r.db, func(tx pgx.Tx) error {
		var reservation Reservation
		err := tx.QueryRow(ctx, `
			SELECT order_id, product_id, qty, status FROM inventory.reservations WHERE id = $1 AND source = 'manual' AND application_id=$2 AND shop_id=$3 FOR UPDATE`,
			id, p.ApplicationID, p.ShopID).Scan(&reservation.OrderID, &reservation.ProductID, &reservation.Qty, &reservation.Status)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrReservationNotFound
		}
		if err != nil || reservation.Status != ReservationStatusReserved {
			return err
		}
		if err := release(ctx, tx, manualReservation, reservation.OrderID, &id); err != nil {
			return err
		}
		return enqueue(ctx, tx, reservation.OrderID, "inventory.reservation_released", traceID, map[string]any{
			"order_id": reservation.OrderID, "reservation_id": id, "product_id": reservation.ProductID, "qty": reservation.Qty,
		})
	})
}

func (r *Repository) ReleaseReservationsByOrderID(ctx context.Context, orderID uuid.UUID, sourceEvent, traceID string) error {
	if orderID == uuid.Nil || (sourceEvent != "order.failed" && sourceEvent != "order.cancelled") {
		return ErrInvalidQuantity
	}
	p := scope.FromContext(ctx)
	if !slices.Contains(r.pairs, p) {
		return errScope
	}
	return pgx.BeginFunc(ctx, r.db, func(tx pgx.Tx) error {
		// Record even an early cancellation, so a late order.created cannot reserve it again.
		tag, err := tx.Exec(ctx, `
			INSERT INTO inventory.reservation_orders (order_id, source, items, outcome,application_id,shop_id) VALUES ($1, 'orders', '[]', 'released',$2,$3)
			ON CONFLICT (application_id,shop_id,order_id,source) DO UPDATE SET outcome = 'released'
			WHERE reservation_orders.outcome <> 'released'
			AND ($4 = 'order.cancelled' OR reservation_orders.outcome NOT IN ('committed','awaiting_items'))`,
			orderID, p.ApplicationID, p.ShopID, sourceEvent)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		if err := release(ctx, tx, ordersReservation, orderID, nil); err != nil {
			return err
		}
		return enqueue(ctx, tx, orderID, "inventory.released", traceID, map[string]any{
			"order_id": orderID, "source_event": sourceEvent, "action": "released_reservations",
		})
	})
}
