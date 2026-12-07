package target

import (
	"slices"
	"strings"
	"testing"
)

func collectKeys(targets []Target) []string {
	keys := []string{}
	for _, found := range targets {
		keys = append(keys, found.Key())
	}
	return keys
}

func TestExtractTargetLinks_Cases(t *testing.T) {
	cases := []struct {
		name string
		text string
		want []string
	}{
		{
			name: "greenhouse, lever and ashby with a lookalike and a bad slug",
			text: "Apply at https://boards.greenhouse.io/AcmeLabs/jobs/123 or https://jobs.lever.co/beta-co, " +
				"see (https://jobs.ashbyhq.com/gamma). Not https://boards.greenhouse.io.evil.com/acme " +
				"nor https://jobs.lever.co/../admin",
			want: []string{"greenhouse:acmelabs", "lever:beta-co", "ashby:gamma"},
		},
		{
			name: "every other slug format",
			text: "https://job-boards.greenhouse.io/delta https://apply.workable.com/epsilon/ " +
				"https://careers.smartrecruiters.com/Zeta https://eta.recruitee.com/o/backend " +
				"https://theta.teamtailor.com/jobs https://iota.jobs.personio.de/job/1 " +
				"https://kappa.jobs.personio.com https://lambda.gupy.io/jobs/9 https://remotive.com/remote-jobs/software-dev",
			want: []string{
				"greenhouse:delta", "workable:epsilon", "smartrecruiters:zeta", "recruitee:eta", "teamtailor:theta",
				"personio:iota", "personio:kappa", "gupy:lambda", "remotive:software-dev",
			},
		},
		{
			name: "subdomain lookalikes",
			text: "https://acme.recruitee.com.evil.net https://x.acme.gupy.io.attacker https://acme.gupy.iox",
			want: []string{},
		},
		{
			name: "same board twice",
			text: "https://jobs.lever.co/acme and http://JOBS.LEVER.CO/Acme?ref=1",
			want: []string{"lever:acme"},
		},
		{
			name: "64-character slug",
			text: "https://jobs.lever.co/a" + strings.Repeat("b", 63),
			want: []string{},
		},
		{name: "no link", text: "remote golang role", want: []string{}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			found := ExtractTargetLinks(testCase.text)
			if got := collectKeys(found); !slices.Equal(got, testCase.want) {
				t.Fatalf("targets = %v, want %v", got, testCase.want)
			}
			for _, extracted := range found {
				if extracted.Origin() != OriginDiscovered || extracted.State() != StateCandidate {
					t.Fatalf("target = %+v", extracted)
				}
			}
		})
	}
}
