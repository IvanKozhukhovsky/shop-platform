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
)

var (
	ErrStockNotFound       = errors.New("stock not found")
	ErrReservationNotFound = errors.New("reservation not found")
	ErrInsufficientStock   = errors.New("insufficient stock")
	ErrInvalidQuantity     = errors.New("invalid order, product or quantity")
	ErrRequestConflict     = errors.New("request does not match previous operation")
	ErrOrderReleased       = errors.New("reservation already released")
)

type reservationSource string

const (
	manualReservation reservationSource = "manual"
	ordersReservation reservationSource = "orders"
)

type Repository struct {
	db *pgxpool.Pool
}

func NewRepository(db *pgxpool.Pool, _ *zap.Logger) *Repository {
	return &Repository{db: db}
}

func (r *Repository) GetStock(ctx context.Context, productID uuid.UUID) (*Stock, error) {
	var stock Stock
	err := r.db.QueryRow(ctx,
		`SELECT product_id, qty, updated_at FROM inventory.stocks WHERE product_id = $1`, productID,
	).Scan(&stock.ProductID, &stock.Qty, &stock.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrStockNotFound
	}
	return &stock, err
}

// The key, stock change, response and event commit together. A concurrent
// caller waits on the unique key and replays only a matching request.
func (r *Repository) mutate(ctx context.Context, key string, request, response any, fn func(pgx.Tx) error) error {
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
				INSERT INTO inventory.idempotency_keys (key, key_hash, request_hash, expires_at)
				VALUES ($1, $2, $3, NOW() + interval '24 hours')
				ON CONFLICT (key_hash) DO UPDATE SET request_hash = EXCLUDED.request_hash,
				    created_at = NOW(), expires_at = EXCLUDED.expires_at, response = NULL, status = 'processing'
				WHERE idempotency_keys.expires_at <= NOW()`, key, hash, reqHash)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				var storedHash, status string
				var cached []byte
				if err := tx.QueryRow(ctx, `
					SELECT COALESCE(request_hash, ''), status, response FROM inventory.idempotency_keys
					WHERE key_hash = $1`, hash).Scan(&storedHash, &status, &cached); err != nil {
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
		_, err = tx.Exec(ctx, `UPDATE inventory.idempotency_keys SET response = $1, status = $2 WHERE key_hash = $3`,
			data, status, hash)
		return err
	})
	if err != nil {
		return err
	}
	return rejection
}

func (r *Repository) AdjustStock(ctx context.Context, req *AdjustStockRequest, key, traceID string) (*AdjustStockResponse, error) {
	var response AdjustStockResponse
	err := r.mutate(ctx, key, req, &response, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `
			INSERT INTO inventory.stocks (product_id, qty) VALUES ($1, GREATEST(0, $2))
			ON CONFLICT (product_id) DO UPDATE
			SET qty = GREATEST(0, stocks.qty + $2), updated_at = NOW()
			RETURNING product_id, qty`, req.ProductID, req.Delta).Scan(&response.ProductID, &response.Qty)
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
	orderID := req.OrderID
	var reservations []*ReservationResponse
	err = r.mutate(ctx, key, CreateReservationRequest{OrderID: orderID, Items: items}, &reservations, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			INSERT INTO inventory.reservation_orders (order_id, source, items, outcome) VALUES ($1, $2, $3, 'reserved')
			ON CONFLICT (order_id, source) DO NOTHING`, orderID, source, items)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			var outcome string
			var matches bool
			err := tx.QueryRow(ctx, `SELECT outcome, items = $3 FROM inventory.reservation_orders
				WHERE order_id = $1 AND source = $2 FOR UPDATE`, orderID, source, items).Scan(&outcome, &matches)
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
				FROM inventory.reservations WHERE order_id = $1 AND source = $2 ORDER BY product_id, id`, orderID, source)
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
			err := tx.QueryRow(ctx, `SELECT qty FROM inventory.stocks WHERE product_id = $1 FOR UPDATE`,
				item.ProductID).Scan(&available)
			if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
			if available < item.Qty {
				if _, err := tx.Exec(ctx, `UPDATE inventory.reservation_orders SET outcome = 'insufficient' WHERE order_id = $1 AND source = $2`, orderID, source); err != nil {
					return err
				}
				if source != ordersReservation {
					return ErrInsufficientStock
				}
				if err := enqueue(ctx, tx, orderID, "inventory.insufficient", traceID, req.eventData(map[string]any{
					"order_id": orderID, "items": items, "reason": "insufficient_stock",
				})); err != nil {
					return err
				}
				return ErrInsufficientStock
			}
		}

		payload := make([]map[string]any, 0, len(items))
		for _, item := range items {
			if _, err := tx.Exec(ctx, `UPDATE inventory.stocks SET qty = qty - $1, updated_at = NOW() WHERE product_id = $2`,
				item.Qty, item.ProductID); err != nil {
				return err
			}
			reservation := &ReservationResponse{OrderID: orderID, ProductID: item.ProductID, Qty: item.Qty, Status: string(ReservationStatusReserved)}
			err := tx.QueryRow(ctx, `
				INSERT INTO inventory.reservations (order_id, product_id, qty, status, source) VALUES ($1, $2, $3, $4, $5)
				RETURNING id, created_at, updated_at`, orderID, item.ProductID, item.Qty, reservation.Status, source,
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
		return enqueue(ctx, tx, orderID, "inventory.reserved", traceID, req.eventData(map[string]any{
			"order_id": orderID, "reservations": payload,
		}))
	})
	if err != nil {
		return nil, err
	}
	return reservations, nil
}

// Only rows transitioned by this transaction can put units back into stock.
func release(ctx context.Context, tx pgx.Tx, source reservationSource, orderID uuid.UUID, id *uuid.UUID) error {
	_, err := tx.Exec(ctx, `
		WITH released AS (
			UPDATE inventory.reservations SET status = 'released', updated_at = NOW(), released_at = NOW()
			WHERE order_id = $1 AND source = $2 AND ($3::uuid IS NULL OR id = $3) AND status = 'reserved'
			RETURNING product_id, qty
		), totals AS (
			SELECT product_id, SUM(qty) AS qty FROM released GROUP BY product_id
		), locked AS (
			SELECT s.product_id, t.qty FROM inventory.stocks s JOIN totals t USING (product_id)
			ORDER BY s.product_id FOR UPDATE OF s
		)
		UPDATE inventory.stocks s SET qty = s.qty + locked.qty, updated_at = NOW()
		FROM locked WHERE s.product_id = locked.product_id`, orderID, source, id)
	return err
}

func (r *Repository) ReleaseReservation(ctx context.Context, id uuid.UUID, traceID string) error {
	return pgx.BeginFunc(ctx, r.db, func(tx pgx.Tx) error {
		var reservation Reservation
		err := tx.QueryRow(ctx, `
			SELECT order_id, product_id, qty, status FROM inventory.reservations WHERE id = $1 AND source = 'manual' FOR UPDATE`,
			id).Scan(&reservation.OrderID, &reservation.ProductID, &reservation.Qty, &reservation.Status)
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
	return pgx.BeginFunc(ctx, r.db, func(tx pgx.Tx) error {
		// Record even an early cancellation, so a late order.created cannot reserve it again.
		tag, err := tx.Exec(ctx, `
			INSERT INTO inventory.reservation_orders (order_id, source, items, outcome) VALUES ($1, 'orders', '[]', 'released')
			ON CONFLICT (order_id, source) DO UPDATE SET outcome = 'released' WHERE reservation_orders.outcome <> 'released'`, orderID)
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
