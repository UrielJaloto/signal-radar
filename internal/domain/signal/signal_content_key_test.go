package signal

import "testing"

func TestBuildContentKey_Cases(t *testing.T) {
	stopWords := []string{"Inc", "Remote", "Sênior"}
	cases := []struct {
		name         string
		organization string
		title        string
		want         string
	}{
		{name: "plain", organization: "Acme Labs", title: "Backend Engineer", want: "acme labs|backend engineer"},
		{name: "same company and title written another way", organization: "ACME Labs, Inc.", title: "Senior  Backend-Engineer (Remote)", want: "acme labs|backend engineer"},
		{name: "accents folded", organization: "Ação Ltda", title: "Engenheira de Software", want: "acao ltda|engenheira de software"},
		{name: "symbols kept", organization: "Acme", title: "C++ and C# developer", want: "acme|c++ and c# developer"},
		{name: "empty title", organization: "Acme", title: "", want: ""},
		{name: "title of stop words only", organization: "Acme", title: "Remote", want: ""},
		{name: "punctuation only title", organization: "Acme", title: " -- ", want: ""},
		{name: "empty organization", organization: "", title: "Go developer", want: "|go developer"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if got := BuildContentKey(testCase.organization, testCase.title, stopWords); got != testCase.want {
				t.Fatalf("key = %q, want %q", got, testCase.want)
			}
		})
	}
}
