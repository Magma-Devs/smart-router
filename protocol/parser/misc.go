package parser

import "github.com/magma-Devs/smart-router/utils"

// CapStringLen caps a log field at 250 bytes: a longer string keeps its first 150 and last 100
// bytes around "...Truncated...", cut on rune boundaries by utils.CutMiddle. utils.FormatLongString
// makes the same cut for a budget its caller picks, split two thirds and one third, with its own
// marker; the two stay separate functions because their output is what existing log lines show.
//
// A string the cut shortens is redacted before it is cut, by utils.CutMiddleRedacted, so no part of
// a secret survives the cut; its cost follows the cut, not the string. A string the cut leaves whole,
// which is nearly every one, is left to the log layer.
func CapStringLen(inp string) string {
	if len(inp) <= 250 {
		return inp
	}
	return utils.CutMiddleRedacted(inp, 150, 100, "...Truncated...")
}

// CapForDebugLine is CapStringLen of data for a field only a debug-level line writes. With debug off
// the line is dropped, so the field is neither copied nor capped: it comes back empty.
func CapForDebugLine(data []byte) string {
	if !utils.IsDebugEnabled() {
		return ""
	}
	return CapStringLen(string(data))
}
