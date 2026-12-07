package target

import (
	"regexp"
	"slices"
	"strings"
)

const (
	slugCapture    = `([A-Za-z0-9][A-Za-z0-9-]{0,62})`
	hostTerminator = `(?:[/?#"'<>()\s,;!]|$)`
	pathTerminator = `(?:[/?#"'<>()\s,;!.]|$)`
)

const (
	GreenhouseLinkPattern      = `https?://(?:job-)?boards\.greenhouse\.io/` + slugCapture + pathTerminator
	LeverLinkPattern           = `https?://jobs\.lever\.co/` + slugCapture + pathTerminator
	AshbyLinkPattern           = `https?://jobs\.ashbyhq\.com/` + slugCapture + pathTerminator
	WorkableLinkPattern        = `https?://apply\.workable\.com/` + slugCapture + pathTerminator
	SmartRecruitersLinkPattern = `https?://(?:jobs|careers)\.smartrecruiters\.com/` + slugCapture + pathTerminator
	RecruiteeLinkPattern       = `https?://` + slugCapture + `\.recruitee\.com` + hostTerminator
	TeamtailorLinkPattern      = `https?://` + slugCapture + `\.teamtailor\.com` + hostTerminator
	PersonioLinkPattern        = `https?://` + slugCapture + `\.jobs\.personio\.(?:de|com)` + hostTerminator
	GupyLinkPattern            = `https?://` + slugCapture + `\.gupy\.io` + hostTerminator
	RemotiveLinkPattern        = `https?://remotive\.com/remote-jobs/` + slugCapture + pathTerminator
)

type linkRecognizer struct {
	format  string
	pattern *regexp.Regexp
}

var linkRecognizers = []linkRecognizer{
	{format: FormatGreenhouse, pattern: compileLinkPattern(GreenhouseLinkPattern)},
	{format: FormatLever, pattern: compileLinkPattern(LeverLinkPattern)},
	{format: FormatAshby, pattern: compileLinkPattern(AshbyLinkPattern)},
	{format: FormatWorkable, pattern: compileLinkPattern(WorkableLinkPattern)},
	{format: FormatSmartRecruiters, pattern: compileLinkPattern(SmartRecruitersLinkPattern)},
	{format: FormatRecruitee, pattern: compileLinkPattern(RecruiteeLinkPattern)},
	{format: FormatTeamtailor, pattern: compileLinkPattern(TeamtailorLinkPattern)},
	{format: FormatPersonio, pattern: compileLinkPattern(PersonioLinkPattern)},
	{format: FormatGupy, pattern: compileLinkPattern(GupyLinkPattern)},
	{format: FormatRemotive, pattern: compileLinkPattern(RemotiveLinkPattern)},
}

func compileLinkPattern(pattern string) *regexp.Regexp {
	return regexp.MustCompile(`(?i)` + pattern)
}

func ExtractTargetLinks(text string) []Target {
	targets := []Target{}
	for _, recognizer := range linkRecognizers {
		targets = recognizer.appendTargets(targets, text)
	}
	return targets
}

func (r linkRecognizer) appendTargets(targets []Target, text string) []Target {
	for _, match := range r.pattern.FindAllStringSubmatch(text, -1) {
		found, err := NewTarget(r.format, strings.ToLower(match[1]), OriginDiscovered)
		if err != nil || slices.ContainsFunc(targets, found.hasSameKey) {
			continue
		}
		targets = append(targets, found)
	}
	return targets
}

func (t Target) hasSameKey(other Target) bool {
	return t.Key() == other.Key()
}
