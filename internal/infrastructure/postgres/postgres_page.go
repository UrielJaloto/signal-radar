package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/UrielJaloto/signal-radar/internal/domain/page"
)

type rowQuery struct {
	statement string
	arguments []any
}

type pageQuery struct {
	statement string
	tenantID  string
	cursor    page.Cursor
	limit     page.Limit
}

type listedRow[T any] struct {
	value  T
	cursor page.Cursor
}

type rowScanner[T any] func(row pgx.CollectableRow) (T, page.Cursor, error)

func findOne[T any](ctx context.Context, database *Database, query rowQuery, scan rowScanner[T]) (T, bool, error) {
	rows, _ := selectQuerier(ctx, database).Query(ctx, query.statement, query.arguments...)
	found, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (T, error) {
		value, _, err := scan(row)
		return value, err
	})
	var empty T
	if err != nil {
		return empty, false, wrapError("finding row", err)
	}
	if len(found) == 0 {
		return empty, false, nil
	}
	return found[0], true, nil
}

func findTenantRow[T any](ctx context.Context, database *Database, tenantID string, query rowQuery, scan rowScanner[T]) (T, bool, error) {
	var value T
	var isFound bool
	err := NewTransactionRunner(database).Run(ctx, tenantID, func(scoped context.Context) error {
		var err error
		value, isFound, err = findOne(scoped, database, query, scan)
		return err
	})
	return value, isFound, err
}

func listPage[T any](ctx context.Context, database *Database, query pageQuery, scan rowScanner[T]) ([]T, page.Cursor, error) {
	cursorTime, cursorID := readCursorArguments(query.cursor)
	rows, _ := selectQuerier(ctx, database).Query(ctx, query.statement, query.tenantID, cursorTime, cursorID, int(query.limit)+1)
	listed, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (listedRow[T], error) {
		value, cursor, err := scan(row)
		return listedRow[T]{value: value, cursor: cursor}, err
	})
	if err != nil {
		return nil, page.Cursor{}, wrapError("listing page", err)
	}
	next := page.Cursor{}
	if len(listed) > int(query.limit) {
		listed = listed[:query.limit]
		next = listed[len(listed)-1].cursor
	}
	values := make([]T, 0, len(listed))
	for _, row := range listed {
		values = append(values, row.value)
	}
	return values, next, nil
}

func readCursorArguments(cursor page.Cursor) (*time.Time, *string) {
	if cursor.IsZero() {
		return nil, nil
	}
	publishedAt, id := cursor.PublishedAt(), cursor.ID()
	return &publishedAt, &id
}

func countMatchingRows(ctx context.Context, database *Database, query rowQuery) (int, error) {
	var count int
	err := selectQuerier(ctx, database).QueryRow(ctx, query.statement, query.arguments...).Scan(&count)
	return count, wrapError("counting rows", err)
}

func deleteRow(ctx context.Context, database *Database, query rowQuery, missing error) error {
	tag, err := selectQuerier(ctx, database).Exec(ctx, query.statement, query.arguments...)
	if err != nil {
		return wrapError("deleting row", err)
	}
	if tag.RowsAffected() == 0 {
		return missing
	}
	return nil
}

func mapConstraintError(operation string, err error, code string, sentinel error) error {
	if readErrorCode(err) == code {
		return sentinel
	}
	return wrapError(operation, err)
}

func toNullableText(text string) *string {
	if text == "" {
		return nil
	}
	return &text
}

func readNullableText(text *string) string {
	if text == nil {
		return ""
	}
	return *text
}

func toNullableTime(moment time.Time) *time.Time {
	if moment.IsZero() {
		return nil
	}
	return &moment
}

func readNullableTime(moment *time.Time) time.Time {
	if moment == nil {
		return time.Time{}
	}
	return moment.UTC()
}

func toTextArray(values []string) []string {
	if values == nil {
		return []string{}
	}
	return values
}
