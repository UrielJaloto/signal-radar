//go:build integration

package postgres

import (
	"context"
	"slices"
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/services/indexing"
)

func buildPosting(tenantID, format string, number int, contentKey string) indexing.StoredSignal {
	posting := buildFixtureSignal(tenantID, number)
	posting.Source, posting.SourceID, posting.ContentKey = signal.SourceDocument, format, contentKey
	posting.Attributes = map[string]string{signal.AttributeTitle: "Go Engineer"}
	return posting
}

func readTenantSignals(t *testing.T, database *Database, tenantID string) []indexing.StoredSignal {
	t.Helper()
	var found []indexing.StoredSignal
	err := runInTenant(database, tenantID, func(ctx context.Context) error {
		var err error
		found, err = NewSignalRepository(database).SearchSignals(ctx, indexing.SearchQuery{TenantID: tenantID, Limit: 50})
		return err
	})
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	return found
}

func insertPostings(t *testing.T, repository SignalRepository, postings ...indexing.StoredSignal) int {
	t.Helper()
	inserted, err := repository.InsertSignals(context.Background(), postings)
	if err != nil {
		t.Fatalf("insert: %v", err)
	}
	return inserted
}

func TestSignalRepository_Store_FoldsSameContentKey(t *testing.T) {
	database := migrateTestDatabase(t).connect(t, "radar_index")
	repository := NewSignalRepository(database)
	insertPostings(t, repository, buildPosting(tenantA, "greenhouse", 1, "acme|go engineer"), buildPosting(tenantA, "lever", 2, "acme|go engineer"))
	found := readTenantSignals(t, database, tenantA)
	if len(found) != 1 {
		t.Fatalf("rows = %d", len(found))
	}
	folded := found[0]
	if len(folded.URLs) != 2 || !slices.Equal(folded.Sources, []string{"greenhouse", "lever"}) || folded.Status != signal.StatusNew {
		t.Fatalf("folded = %+v", folded)
	}
	if folded.Attributes[signal.AttributeTitle] != "Go Engineer" || folded.ContentKey != "acme|go engineer" {
		t.Fatalf("attributes = %v", folded.Attributes)
	}
}

func TestSignalRepository_Store_EmptyKeyNeverFolds(t *testing.T) {
	database := migrateTestDatabase(t).connect(t, "radar_index")
	insertPostings(t, NewSignalRepository(database), buildPosting(tenantA, "greenhouse", 1, ""), buildPosting(tenantA, "lever", 2, ""))
	if found := readTenantSignals(t, database, tenantA); len(found) != 2 {
		t.Fatalf("rows = %d", len(found))
	}
}

func TestSignalRepository_Store_Replay(t *testing.T) {
	database := migrateTestDatabase(t).connect(t, "radar_index")
	repository := NewSignalRepository(database)
	first, second := buildPosting(tenantA, "greenhouse", 1, "acme|go engineer"), buildPosting(tenantA, "lever", 2, "acme|go engineer")
	if inserted := insertPostings(t, repository, first, second); inserted != 2 {
		t.Fatalf("first pass changed %d rows", inserted)
	}
	before := readTenantSignals(t, database, tenantA)
	if changed := insertPostings(t, repository, first, second); changed != 0 {
		t.Fatalf("replay changed %d rows", changed)
	}
	if after := readTenantSignals(t, database, tenantA); !slices.EqualFunc(before, after, func(left, right indexing.StoredSignal) bool {
		return slices.Equal(left.URLs, right.URLs) && slices.Equal(left.Sources, right.Sources) && left.Status == right.Status
	}) {
		t.Fatalf("before = %+v, after = %+v", before, after)
	}
}

func TestSignalRepository_Withdraw_OtherSourceAlive(t *testing.T) {
	database := migrateTestDatabase(t).connect(t, "radar_index")
	repository := NewSignalRepository(database)
	first, second := buildPosting(tenantA, "greenhouse", 1, "acme|go engineer"), buildPosting(tenantA, "lever", 2, "acme|go engineer")
	insertPostings(t, repository, first, second)
	if withdrawn, err := repository.WithdrawSignals(context.Background(), []string{first.Fingerprint}); err != nil || withdrawn != 1 {
		t.Fatalf("withdrawn = %d, error = %v", withdrawn, err)
	}
	if found := readTenantSignals(t, database, tenantA); found[0].Status != signal.StatusNew {
		t.Fatalf("status = %s", found[0].Status)
	}
	if _, err := repository.WithdrawSignals(context.Background(), []string{second.Fingerprint}); err != nil {
		t.Fatal(err)
	}
	if found := readTenantSignals(t, database, tenantA); found[0].Status != signal.StatusWithdrawn {
		t.Fatalf("status = %s", found[0].Status)
	}
	insertPostings(t, repository, second)
	if found := readTenantSignals(t, database, tenantA); found[0].Status != signal.StatusNew {
		t.Fatalf("republished status = %s", found[0].Status)
	}
}

func TestSignalRepository_Store_OtherTenantInvisible(t *testing.T) {
	database := migrateTestDatabase(t).connect(t, "radar_index")
	insertPostings(t, NewSignalRepository(database), buildPosting(tenantA, "greenhouse", 1, "acme|go engineer"))
	if found := readTenantSignals(t, database, tenantB); len(found) != 0 {
		t.Fatalf("tenant B sees %d rows", len(found))
	}
}

func TestSignalRepository_UpdateStatus_Cases(t *testing.T) {
	database := migrateTestDatabase(t).connect(t, "radar_index")
	repository := NewSignalRepository(database)
	posting := buildPosting(tenantA, "greenhouse", 1, "acme|go engineer")
	insertPostings(t, repository, posting)
	cases := []struct {
		change  indexing.StatusChange
		isFound bool
	}{
		{change: indexing.StatusChange{TenantID: tenantA, Fingerprint: posting.Fingerprint, Status: signal.StatusDone}, isFound: true},
		{change: indexing.StatusChange{TenantID: tenantA, Fingerprint: "ghost", Status: signal.StatusDone}},
		{change: indexing.StatusChange{TenantID: tenantB, Fingerprint: posting.Fingerprint, Status: signal.StatusDismissed}},
	}
	for _, testCase := range cases {
		var isFound bool
		err := runInTenant(database, testCase.change.TenantID, func(ctx context.Context) error {
			var err error
			isFound, err = repository.UpdateStatus(ctx, testCase.change)
			return err
		})
		if err != nil || isFound != testCase.isFound {
			t.Fatalf("%+v: found = %v, error = %v", testCase.change, isFound, err)
		}
	}
	if found := readTenantSignals(t, database, tenantA); found[0].Status != signal.StatusDone {
		t.Fatalf("status = %s", found[0].Status)
	}
	err := runInTenant(database, tenantA, func(ctx context.Context) error {
		_, err := repository.UpdateStatus(ctx, indexing.StatusChange{TenantID: tenantA, Fingerprint: posting.Fingerprint, Status: "archived"})
		return err
	})
	if err == nil {
		t.Fatal("unknown status accepted by the database")
	}
}
