package rpcInterfaceMessages

// RedactGraphQLSignedBytes replaces the signed bytes in text, a GraphQL request or reply a log line
// carries, with [REDACTED:<n>], n the number of characters taken out (MAG-5122; Part I R-L logs,
// Part II Appendix C item 5): each run of base64 longer than 66 characters, a JSON escape of a base64
// symbol counting as part of the run (redactSignedBytesRuns). Base64 is the encoding the chain's list
// names for the bytes (MAG-4909, Sui data 4). Hex is part of the base64 alphabet, so a transaction a
// chain signs in 0x-hex is cut by the same rule, as Part I R-L cuts a 0x-hex run longer than 66
// characters. Redact before cutting a text to a log's length: a cut that lands inside the bytes can
// leave a piece too short to match.
func RedactGraphQLSignedBytes(text string) string {
	return redactSignedBytesRuns(text, false)
}

// RedactSignedBytes is RedactGraphQLSignedBytes, for the log lines that hold the request as a
// message rather than as the GraphQL interface.
func (gm *GraphQLMessage) RedactSignedBytes(text string) string {
	return RedactGraphQLSignedBytes(text)
}
