package common

import (
	"encoding/json"
	"net/url"
	"regexp"
	"strings"
)

// RequestCarriesNotFoundWords reports whether request, a client request's own words (RequestWords),
// holds the words of a row that reads, on chainID, a not-found the not-found rule treats as the
// answer: a not-found row (IsNotFoundRow), or bitcoind's -5 transaction or block not-found
// (IsNotFoundAnswer), among the router's rows for the chain's family and the chain's spec rows. A
// node may quote a request in its own error (restNodeSentence), and the rows then read the request's
// words in the node's reply: a reply that quotes such a request can read as a not-found though the
// node said something else. Such a not-found settles no held strike (MAG-6332). A row matched by its
// code alone has no words for a request to carry.
func RequestCarriesNotFoundWords(chainID, request string) bool {
	if request == "" {
		return false
	}
	family := GetChainFamilyOrDefault(chainID)
	lowered := strings.ToLower(request)
	for _, mapping := range notFoundRowsOf(family) {
		if rowWordsIn(mapping.Matcher, request, lowered) {
			return true
		}
	}
	return specRowWordsIn(ChainErrorPolicyOf(chainID), family, request, lowered)
}

// specRowWordsIn reports whether request holds the words of one of policy's spec rows whose verdict
// is a not-found the not-found rule treats as the answer (countsAsNotFound), read as errorRowMatches
// reads a row's words: its contains in any case, its regex as written (regexInWords). The rows are
// read at every stage, so their words count from the moment the rows act (ChainErrorPolicy.ActsOn).
func specRowWordsIn(policy *ChainErrorPolicy, family ChainFamily, request, lowered string) bool {
	section := policy.Section()
	if section == nil {
		return false
	}
	for _, row := range section.Rows {
		if row == nil || row.Disabled || !countsAsNotFound(family, policy.VerdictOf(row)) {
			continue
		}
		if row.Contains != "" && strings.Contains(lowered, strings.ToLower(row.Contains)) {
			return true
		}
		if row.Regex != "" {
			if re, err := compiledRowRegex(row.Regex); err == nil && regexInWords(re, request) {
				return true
			}
		}
	}
	return false
}

// notFoundRowsOf is every row a chain of family reads, in any table and on any transport, whose
// verdict the not-found rule may treat as the answer (countsAsNotFound).
func notFoundRowsOf(family ChainFamily) []errorMapping {
	tables := [][]errorMapping{chainErrorMappings[family]}
	if family == ChainFamilyXRP {
		tables = append(tables, xrpFirstRows)
	}
	for _, rows := range chainInterfaceErrorMappings[family] {
		tables = append(tables, rows)
	}
	for _, rows := range genericErrorMappings {
		tables = append(tables, rows)
	}
	var rows []errorMapping
	for _, table := range tables {
		for _, mapping := range table {
			if countsAsNotFound(family, mapping.RouterError) {
				rows = append(rows, mapping)
			}
		}
	}
	return rows
}

// countsAsNotFound reports whether verdict, read on a chain of family, may be a not-found the
// not-found rule treats as the answer: a not-found row, or on Bitcoin a transaction or block
// not-found (IsNotFoundAnswer, whose -5 the row's own code or the reply's decides).
func countsAsNotFound(family ChainFamily, verdict *RouterError) bool {
	if IsNotFoundRow(verdict) {
		return true
	}
	return family == ChainFamilyBitcoin && (verdict == RouterErrorChainTxNotFound || verdict == RouterErrorChainBlockNotFound)
}

// rowWordsIn reports whether the words matcher reads in a reply's message are in request (lowered is
// request in lower case, as the substring rows match). A matcher of a code alone has no words.
func rowWordsIn(matcher ErrorMatcher, request, lowered string) bool {
	switch m := matcher.(type) {
	case messageContainsMatcher:
		return strings.Contains(lowered, m.substring)
	case codeAndMessageMatcher:
		return strings.Contains(lowered, m.substring)
	case messageRegexMatcher:
		return regexInWords(m.re, request)
	case codeAndMessageRegexMatcher:
		return regexInWords(m.re, request)
	case cometBFTInternalErrorMatcher:
		return regexInWords(m.re, request)
	case familyScopedMatcher:
		return rowWordsIn(m.ErrorMatcher, request, lowered)
	case evmJSONRPCScopedMatcher:
		return rowWordsIn(m.ErrorMatcher, request, lowered)
	}
	return false
}

// regexInWords reports whether re matches request as a whole or one of its lines on its own:
// RequestWords writes each string of the request's JSON and each form of its url on a line of its
// own. A row that reads a node's sentence at the start of its message (bitcoindSentence,
// restNodeSentence) is read against each of them as a message that opens with it.
func regexInWords(re *regexp.Regexp, request string) bool {
	if re.MatchString(request) {
		return true
	}
	for line := range strings.SplitSeq(request, "\n") {
		if re.MatchString(line) {
			return true
		}
	}
	return false
}

// RequestWords is a request's own text as a node reads it, for RequestCarriesNotFoundWords: its body
// as sent, every string its JSON holds with JSON's escapes read ("-" is "-"), and its url path
// and query with their escapes read. A node quotes what it read, so the words a reply may quote from
// the request are in this text.
func RequestWords(body []byte, apiURL string) string {
	var words strings.Builder
	words.Write(body)
	var decoded any
	if json.Unmarshal(body, &decoded) == nil {
		appendJSONStrings(&words, decoded)
	}
	if apiURL != "" {
		words.WriteString("\n")
		words.WriteString(apiURL)
		if unescaped, err := url.PathUnescape(apiURL); err == nil {
			words.WriteString("\n")
			words.WriteString(unescaped)
		}
		if unescaped, err := url.QueryUnescape(apiURL); err == nil {
			words.WriteString("\n")
			words.WriteString(unescaped)
		}
	}
	return words.String()
}

// appendJSONStrings writes every string value holds, its object keys included, to words, one per line.
func appendJSONStrings(words *strings.Builder, value any) {
	switch v := value.(type) {
	case string:
		words.WriteString("\n")
		words.WriteString(v)
	case []any:
		for _, element := range v {
			appendJSONStrings(words, element)
		}
	case map[string]any:
		for key, element := range v {
			words.WriteString("\n")
			words.WriteString(key)
			appendJSONStrings(words, element)
		}
	}
}
