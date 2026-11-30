package consumer

import (
	"context"
	"encoding/base64"
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/services/alerting"
	"github.com/UrielJaloto/signal-radar/internal/services/matching"
)

type fakeApplier struct {
	watches []matching.WatchChange
	rules   []alerting.RuleChange
}

func (f *fakeApplier) ApplyWatchChanges(changes []matching.WatchChange) int {
	f.watches = append(f.watches, changes...)
	return len(changes)
}

func (f *fakeApplier) ApplyRuleChanges(changes []alerting.RuleChange) int {
	f.rules = append(f.rules, changes...)
	return len(changes)
}

func TestWatchChangeDecoder_FollowWatches_SkipsUndecodable(t *testing.T) {
	applier, skips := &fakeApplier{}, &fakeSkips{}
	value := `{"version":1,"name":"Go","query":"golang","sources":["bluesky"],"is_enabled":true}`
	WatchChangeDecoder{}.FollowWatches(applier, skips)(context.Background(), []Record{
		{Topic: "catalog.watches", Key: []byte("t-1:w-1"), Value: []byte(value)}, {Topic: "catalog.watches", Key: []byte("t-1:w-2"), Value: []byte("x")},
	})
	if len(applier.watches) != 1 || applier.watches[0].WatchID != "w-1" || len(skips.reasons) != 1 {
		t.Fatalf("watches %+v skips %v", applier.watches, skips.reasons)
	}
}

func TestRuleChangeDecoder_FollowRules_DecryptsAndSkips(t *testing.T) {
	applier, skips := &fakeApplier{}, &fakeSkips{}
	value := `{"version":1,"watch_id":"w-1","kind":"webhook","destination":"https://hooks.example.com","filters":{"topic":"go"},"is_enabled":true,"secret_ciphertext":"` + base64.StdEncoding.EncodeToString([]byte("sealed:whsec_1")) + `"}`
	NewRuleChangeDecoder(fakeDecrypter{}).FollowRules(applier, skips)(context.Background(), []Record{
		{Topic: "catalog.alert-rules", Key: []byte("t-1:r-1"), Value: []byte(value)}, {Topic: "catalog.alert-rules", Key: []byte("t-1:r-2"), Value: []byte("{")},
	})
	if len(applier.rules) != 1 || applier.rules[0].Secret != "whsec_1" || len(skips.reasons) != 1 {
		t.Fatalf("rules %+v skips %v", applier.rules, skips.reasons)
	}
}
