package rpcInterfaceMessages

import (
	"math/rand/v2"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The regular expressions RedactGraphQLSignedBytes and RedactRESTSignedBytes ran before MAG-6268,
// kept as the rule redactSignedBytesRuns must follow.
var (
	graphQLSignedBytesRunRegexp = regexp.MustCompile(`(?:[A-Za-z0-9+/=]|\\/|\\u00(?:2[bBfF]|3[dD])){67,}`)
	restSignedBytesRunRegexp    = regexp.MustCompile(`(?:[A-Za-z0-9+/=]|\\/|\\u00(?:2[bBfF]|3[dD])|%(?:2[bBfF]|3[dD])){67,}`)
)

// redactSignedBytesRunsByRegexp is redactSignedBytesRuns as the two redactors wrote it before
// MAG-6268.
func redactSignedBytesRunsByRegexp(text string, percent bool) string {
	if len(text) < 67 {
		return text
	}
	runs := graphQLSignedBytesRunRegexp
	if percent {
		runs = restSignedBytesRunRegexp
	}
	return runs.ReplaceAllStringFunc(text, func(run string) string {
		if !strings.ContainsAny(run, "0123456789+/=") {
			return run
		}
		return "[REDACTED:" + strconv.Itoa(len(run)) + "]"
	})
}

// jsonEscaped is the JSON escape of the character whose hex code is hex: a backslash, u00, then hex.
func jsonEscaped(hex string) string {
	return `\` + "u00" + hex
}

// base64Run is n characters of base64 with a digit and a + in every four.
func base64Run(n int) string {
	return strings.Repeat("Ab1+", n/4+1)[:n]
}

// requireRedactedAsTheRegexp checks text on GraphQL's rule and on REST's: the scanner in each mode, and
// the exported redactor that uses that rule, so a redactor wired to the other rule fails here too.
func requireRedactedAsTheRegexp(t *testing.T, text string) {
	t.Helper()
	for _, rule := range []struct {
		percent bool
		name    string
		redact  func(string) string
	}{{false, "RedactGraphQLSignedBytes", RedactGraphQLSignedBytes}, {true, "RedactRESTSignedBytes", RedactRESTSignedBytes}} {
		want := redactSignedBytesRunsByRegexp(text, rule.percent)
		require.Equal(t, want, redactSignedBytesRuns(text, rule.percent), "percent escapes %v, text %q", rule.percent, text)
		require.Equal(t, want, rule.redact(text), "%s, text %q", rule.name, text)
	}
}

// The single pass takes out what the regular expressions took out, and keeps what they kept, at each
// edge of the rule: 66 and 67 units, a word of letters, every escape in either case, an escape cut
// short or not an escape at all, and a run that starts inside an escape (MAG-6268).
func TestRedactSignedBytesRuns_TakesOutWhatTheRegexpDid(t *testing.T) {
	everyEscape := ""
	for _, hex := range []string{"2b", "2B", "2f", "2F", "3d", "3D"} {
		everyEscape += jsonEscaped(hex) + "%" + hex
	}
	for name, text := range map[string]string{
		"empty":                      "",
		"66 units":                   base64Run(66),
		"67 units":                   base64Run(67),
		"67 letters, a word":         strings.Repeat("a", 67),
		"a word, then a digit":       strings.Repeat("a", 100) + "1" + strings.Repeat("b", 5),
		"a run in prose":             "refused " + base64Run(200) + " at height 12",
		"two runs":                   base64Run(80) + " and " + base64Run(90),
		"66 units, a space, 66":      base64Run(66) + " " + base64Run(66),
		"slash escapes":              strings.Repeat(`ab\/`, 30),
		"a JSON escape mid-run":      base64Run(30) + jsonEscaped("2F") + base64Run(36),
		"a percent escape mid-run":   base64Run(40) + "%3D" + base64Run(26),
		"every escape, either case":  strings.Repeat(everyEscape, 4),
		"not escapes":                strings.Repeat(jsonEscaped("2C")+"%2C"+`\`+"u002"+"%4", 20) + base64Run(10),
		"a JSON escape cut short":    base64Run(70) + `\` + "u002",
		"a percent escape cut short": base64Run(70) + "%2",
		"a backslash last":           base64Run(70) + `\`,
		"non-ASCII between runs":     base64Run(70) + "é" + base64Run(70),
		"a form":                     "tx=" + strings.ReplaceAll(base64Run(120), "+", "%2B") + "&memo=hi",
		"63 units from a JSON escape, 67 from its u":                  jsonEscaped("2b") + base64Run(62),
		"62 units from a JSON escape, 66 from its u":                  jsonEscaped("2B") + base64Run(61),
		"66 units from a percent escape, 67 from its 2":               "%2B" + base64Run(65),
		"65 units from a percent escape, 66 from its 2":               "%2b" + base64Run(64),
		"66 units from 3 characters and a JSON escape, 67 from its u": base64Run(3) + jsonEscaped("3D") + base64Run(62),
		"65 units from 2 characters and a JSON escape, 67 from its u": base64Run(2) + jsonEscaped("2f") + base64Run(62),
		"64 units from 1 character and a JSON escape, 67 from its u":  base64Run(1) + jsonEscaped("2B") + base64Run(62),
		"65 units from 3 characters and a JSON escape, 66 from its u": base64Run(3) + jsonEscaped("3D") + base64Run(61),
		"64 units from a slash and a JSON escape, 67 from its u":      `\/` + jsonEscaped("2B") + base64Run(62),
		"64 units from a %2B and a JSON escape, 67 from its u":        "%2B" + jsonEscaped("2f") + base64Run(62),
	} {
		t.Run(name, func(t *testing.T) { requireRedactedAsTheRegexp(t, text) })
	}

	// The edges a chain-at-a-time scan gets wrong, spelled out. A chain of 63 units from an escape's
	// backslash is a run of 67 from its u, and one of 66 from a %2B is a run of 67 from its 2. A JSON
	// escape read from its u gains four units, so it can start a run from as far as the fourth unit of a
	// chain of 66 (k = 3, after 62 + 4 = 66); a percent escape gains one, so only as the chain's first.
	require.Equal(t, `\[REDACTED:67]`, redactSignedBytesRuns(jsonEscaped("2b")+base64Run(62), false))
	require.Equal(t, `%[REDACTED:67]`, redactSignedBytesRuns("%2B"+base64Run(65), true))
	require.Equal(t, base64Run(3)+`\[REDACTED:67]`, redactSignedBytesRuns(base64Run(3)+jsonEscaped("3D")+base64Run(62), false))
	// A percent escape is part of a REST run only.
	text := base64Run(40) + "%3D" + base64Run(30)
	require.Equal(t, "[REDACTED:73]", redactSignedBytesRuns(text, true))
	require.Equal(t, text, redactSignedBytesRuns(text, false))
}

// A text with no run is returned as it came, not copied: the regular expressions copied every text
// twice, a run or not, and walked 67 copies of their pattern for each byte of it, seconds for a 4 MiB
// body under -race (MAG-6268). Either redactor that goes back to one allocates here.
func TestRedactSignedBytes_ReturnsATextWithNoRunUncopied(t *testing.T) {
	body := strings.Repeat("a", 4<<20)
	words := strings.Repeat("refused at height 12, tx 0xAb12 ", 1<<12)
	for name, redact := range map[string]func(string) string{"REST": RedactRESTSignedBytes, "GraphQL": RedactGraphQLSignedBytes} {
		for _, text := range []string{body, words} {
			require.Equal(t, text, redact(text), name)
			require.Zero(t, testing.AllocsPerRun(3, func() { _ = redact(text) }), "%s allocates for a text with no run", name)
		}
	}
}

// The same on generated text, mostly base64 with escapes, broken escapes and separators between, the
// separators spaced so that chains of about 67 units are common.
func TestRedactSignedBytesRuns_TakesOutWhatTheRegexpDidOnGeneratedText(t *testing.T) {
	base64Characters := []string{"a", "Z", "q", "0", "7", "+", "/", "="}
	escapes := []string{`\/`, jsonEscaped("2b"), jsonEscaped("2F"), jsonEscaped("3d"), "%2B", "%2f", "%3D", jsonEscaped("2C"), `\` + "u0", "%2", "%"}
	separators := []string{" ", `"`, "-", "é", `\`, "&"}
	rng := rand.New(rand.NewPCG(6268, 1))
	for range 5000 {
		var text strings.Builder
		separatorOdds := 20 + rng.IntN(120)
		for pieces := rng.IntN(400); pieces > 0; pieces-- {
			switch roll := rng.IntN(separatorOdds); {
			case roll == 0:
				text.WriteString(separators[rng.IntN(len(separators))])
			case roll < 6:
				text.WriteString(escapes[rng.IntN(len(escapes))])
			default:
				text.WriteString(base64Characters[rng.IntN(len(base64Characters))])
			}
		}
		requireRedactedAsTheRegexp(t, text.String())
	}
}

func FuzzRedactSignedBytesRuns(f *testing.F) {
	f.Add(jsonEscaped("2b")+base64Run(62), false)
	f.Add("%2B"+base64Run(65), true)
	f.Add(base64Run(40)+"%3D"+base64Run(30), false)
	f.Add(strings.Repeat(`ab\/`, 30), true)
	f.Fuzz(func(t *testing.T, text string, percent bool) {
		require.Equal(t, redactSignedBytesRunsByRegexp(text, percent), redactSignedBytesRuns(text, percent))
	})
}
