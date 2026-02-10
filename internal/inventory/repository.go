package inventory

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

var (
	ErrStockNotFound        = errors.New("stock not found")
	ErrReservationNotFound  = errors.New("reservation not found")
	ErrInsufficientStock    = errors.New("insufficient stock")
	ErrInvalidQuantity      = errors.New("invalid quantity")
)

type Repository struct {
	db     *pgxpool.Pool
	logger *zap.Logger
}

func NewRepository(db *pgxpool.Pool, logger *zap.Logger) *Repository {
	return &Repository{
		db:     db,
		logger: logger,
	}
}

// GetStock gets stock quantity for a product
func (r *Repository) GetStock(ctx context.Context, productID uuid.UUID) (*Stock, error) {
	var stock Stock
	err := r.db.QueryRow(
		ctx,
		`SELECT product_id, qty, updated_at FROM stocks WHERE product_id = $1`,
		productID,
	).Scan(&stock.ProductID, &stock.Qty, &stock.UpdatedAt)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrStockNotFound
		}
		return nil, err
	}

	return &stock, nil
}

// AdjustStock adjusts stock quantity atomically
func (r *Repository) AdjustStock(ctx context.Context, productID uuid.UUID, delta int) (*Stock, error) {
	var stock Stock
	
	// Use INSERT ... ON CONFLICT to handle both insert and update
	query := `
		INSERT INTO stocks (product_id, qty, updated_at)
		VALUES ($1, GREATEST(0, $2), NOW())
		ON CONFLICT (product_id) DO UPDATE
		SET qty = GREATEST(0, stocks.qty + $2),
		    updated_at = NOW()
		RETURNING product_id, qty, updated_at
	`

	err := r.db.QueryRow(ctx, query, productID, delta).Scan(
		&stock.ProductID,
		&stock.Qty,
		&stock.UpdatedAt,
	)

	if err != nil {
		return nil, err
	}

	return &stock, nil
}

// CreateReservation creates a new reservation
func (r *Repository) CreateReservation(ctx context.Context, orderID, productID uuid.UUID, qty int) (*Reservation, error) {
	if qty <= 0 {
		return nil, ErrInvalidQuantity
	}

	var reservation Reservation
	err := r.db.QueryRow(
		ctx,
		`INSERT INTO reservations (order_id, product_id, qty, status, created_at, updated_at)
		 VALUES ($1, $2, $3, $4, NOW(), NOW())
		 RETURNING id, order_id, product_id, qty, status, created_at, updated_at`,
		orderID, productID, qty, ReservationStatusReserved,
	).Scan(
		&reservation.ID,
		&reservation.OrderID,
		&reservation.ProductID,
		&reservation.Qty,
		&reservation.Status,
		&reservation.CreatedAt,
		&reservation.UpdatedAt,
	)

	if err != nil {
		return nil, err
	}

	return &reservation, nil
}

// GetReservation gets a reservation by ID
func (r *Repository) GetReservation(ctx context.Context, id uuid.UUID) (*Reservation, error) {
	var reservation Reservation
	err := r.db.QueryRow(
		ctx,
		`SELECT id, order_id, product_id, qty, status, created_at, updated_at
		 FROM reservations WHERE id = $1`,
		id,
	).Scan(
		&reservation.ID,
		&reservation.OrderID,
		&reservation.ProductID,
		&reservation.Qty,
		&reservation.Status,
		&reservation.CreatedAt,
		&reservation.UpdatedAt,
	)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrReservationNotFound
		}
		return nil, err
	}

	return &reservation, nil
}

// GetReservationsByOrderID gets all reservations for an order
func (r *Repository) GetReservationsByOrderID(ctx context.Context, orderID uuid.UUID) ([]*Reservation, error) {
	rows, err := r.db.Query(
		ctx,
		`SELECT id, order_id, product_id, qty, status, created_at, updated_at
		 FROM reservations WHERE order_id = $1`,
		orderID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var reservations []*Reservation
	for rows.Next() {
		var reservation Reservation
		if err := rows.Scan(
			&reservation.ID,
			&reservation.OrderID,
			&reservation.ProductID,
			&reservation.Qty,
			&reservation.Status,
			&reservation.CreatedAt,
			&reservation.UpdatedAt,
		); err != nil {
			return nil, err
		}
		reservations = append(reservations, &reservation)
	}

	return reservations, rows.Err()
}

// ReleaseReservation releases a reservation and returns stock
func (r *Repository) ReleaseReservation(ctx context.Context, id uuid.UUID) error {
	// Get reservation first
	reservation, err := r.GetReservation(ctx, id)
	if err != nil {
		return err
	}

	// Only release if it's currently reserved
	if reservation.Status != ReservationStatusReserved {
		return nil // Already released or committed
	}

	// Start transaction
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if rbErr := tx.Rollback(ctx); rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) {
			r.logger.Warn("tx rollback failed",
				zap.Error(rbErr),
			)
		}
	}()

	// Update reservation status
	_, err = tx.Exec(
		ctx,
		`UPDATE reservations SET status = $1, updated_at = NOW() WHERE id = $2`,
		ReservationStatusReleased, id,
	)
	if err != nil {
		return err
	}

	// Return stock
	_, err = tx.Exec(
		ctx,
		`UPDATE stocks SET qty = qty + $1, updated_at = NOW() WHERE product_id = $2`,
		reservation.Qty, reservation.ProductID,
	)
	if err != nil {
		return err
	}

	return tx.Commit(ctx)
}

// ReserveStockAtomically reserves stock in a transaction
func (r *Repository) ReserveStockAtomically(ctx context.Context, productID uuid.UUID, qty int) error {
	if qty <= 0 {
		return ErrInvalidQuantity
	}

	tx, err := r.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if rbErr := tx.Rollback(ctx); rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) {
			r.logger.Warn("tx rollback failed",
				zap.Error(rbErr),
			)
		}
	}()

	// Check and reserve stock
	var currentQty int
	err = tx.QueryRow(
		ctx,
		`SELECT qty FROM stocks WHERE product_id = $1 FOR UPDATE`,
		productID,
	).Scan(&currentQty)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			// Create stock with 0 quantity if doesn't exist
			_, err = tx.Exec(
				ctx,
				`INSERT INTO stocks (product_id, qty, updated_at) VALUES ($1, 0, NOW())`,
				productID,
			)
			if err != nil {
				return err
			}
			currentQty = 0
		} else {
			return err
		}
	}

	if currentQty < qty {
		return ErrInsufficientStock
	}

	// Decrease stock
	_, err = tx.Exec(
		ctx,
		`UPDATE stocks SET qty = qty - $1, updated_at = NOW() WHERE product_id = $2`,
		qty, productID,
	)
	if err != nil {
		return err
	}

	return tx.Commit(ctx)
}

// ReserveStockForOrder reserves stock for multiple products in an order
func (r *Repository) ReserveStockForOrder(ctx context.Context, orderID uuid.UUID, items []ReservationItemRequest) ([]*Reservation, error) {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() {
		if rbErr := tx.Rollback(ctx); rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) {
			r.logger.Warn("tx rollback failed",
				zap.Error(rbErr),
			)
		}
	}()

	var reservations []*Reservation

	for _, item := range items {
		// Check and reserve stock for this product
		var currentQty int
		err = tx.QueryRow(
			ctx,
			`SELECT qty FROM stocks WHERE product_id = $1 FOR UPDATE`,
			item.ProductID,
		).Scan(&currentQty)

		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				// Create stock with 0 quantity if doesn't exist
				_, err = tx.Exec(
					ctx,
					`INSERT INTO stocks (product_id, qty, updated_at) VALUES ($1, 0, NOW())`,
					item.ProductID,
				)
				if err != nil {
					return nil, err
				}
				currentQty = 0
			} else {
				return nil, err
			}
		}

		if currentQty < item.Qty {
			return nil, ErrInsufficientStock
		}

		// Decrease stock
		_, err = tx.Exec(
			ctx,
			`UPDATE stocks SET qty = qty - $1, updated_at = NOW() WHERE product_id = $2`,
			item.Qty, item.ProductID,
		)
		if err != nil {
			return nil, err
		}

		// Create reservation
		var reservation Reservation
		err = tx.QueryRow(
			ctx,
			`INSERT INTO reservations (order_id, product_id, qty, status, created_at, updated_at)
			 VALUES ($1, $2, $3, $4, NOW(), NOW())
			 RETURNING id, order_id, product_id, qty, status, created_at, updated_at`,
			orderID, item.ProductID, item.Qty, ReservationStatusReserved,
		).Scan(
			&reservation.ID,
			&reservation.OrderID,
			&reservation.ProductID,
			&reservation.Qty,
			&reservation.Status,
			&reservation.CreatedAt,
			&reservation.UpdatedAt,
		)
		if err != nil {
			return nil, err
		}

		reservations = append(reservations, &reservation)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}

	return reservations, nil
}

// ReleaseReservationsByOrderID releases all reservations for an order
func (r *Repository) ReleaseReservationsByOrderID(ctx context.Context, orderID uuid.UUID) error {
	reservations, err := r.GetReservationsByOrderID(ctx, orderID)
	if err != nil {
		return err
	}

	for _, reservation := range reservations {
		if reservation.Status == ReservationStatusReserved {
			if err := r.ReleaseReservation(ctx, reservation.ID); err != nil {
				r.logger.Error("failed to release reservation",
					zap.String("reservation_id", reservation.ID.String()),
					zap.Error(err),
				)
				// Continue with other reservations
			}
		}
	}

	return nil
}

