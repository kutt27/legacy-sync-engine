package legacy

import (
	"context"
	"database/sql"
)

type RowIterator interface {
	Next() bool
	Values() []any
	Err() error
	Close() error
}

type Querier interface {
	Query(ctx context.Context, query string, args ...any) (RowIterator, error)
}

func NewQuerier(db *sql.DB) Querier {
	return &sqlQuerier{db: db}
}

type sqlQuerier struct {
	db *sql.DB
}

func (q *sqlQuerier) Query(ctx context.Context, query string, args ...any) (RowIterator, error) {
	rows, err := q.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	cols, err := rows.Columns()
	if err != nil {
		_ = rows.Close()
		return nil, err
	}
	return &sqlRows{rows: rows, width: len(cols)}, nil
}

type sqlRows struct {
	rows  *sql.Rows
	width int
	vals  []any
	err   error
}

func (r *sqlRows) Next() bool {
	if !r.rows.Next() {
		return false
	}
	r.vals = make([]any, r.width)
	ptrs := make([]any, r.width)
	for i := range r.vals {
		ptrs[i] = &r.vals[i]
	}
	if err := r.rows.Scan(ptrs...); err != nil {
		r.err = err
		return false
	}
	return true
}

func (r *sqlRows) Values() []any { return r.vals }

func (r *sqlRows) Err() error {
	if r.err != nil {
		return r.err
	}
	return r.rows.Err()
}

func (r *sqlRows) Close() error { return r.rows.Close() }
