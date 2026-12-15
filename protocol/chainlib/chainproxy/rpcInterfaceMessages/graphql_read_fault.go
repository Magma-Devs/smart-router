package rpcInterfaceMessages

// ReadFaultInErrorsDocument reports whether a reply to this request is a read's GraphQL errors
// document that the read rows file as the provider's fault (MAG-5417): a non-empty errors list,
// under any status, whose verdict is a fault.
//
// The same read can fail this way on every provider at once, so such a fault is counted against a
// provider (toward --bench-after) only once another provider has answered the same request; the
// relay path holds it until then (rpcsmartrouter, readFaultHolder). Everything else about the fault
// is unchanged: the read is retried on another provider and the provider's score takes the
// failure. A write, and a fault read from anything that is not an errors list (a page or a 2xx
// without data, a 5xx with no GraphQL body), is counted at once, as before.
//
// It reads the body once more, and is asked only of a reply already filed as a fault.
func (gm *GraphQLMessage) ReadFaultInErrorsDocument(data []byte, httpStatusCode int) bool {
	if gm == nil || gm.IsMutation() {
		return false
	}
	reply, isResponse := readGraphQLReply(data)
	if !isResponse || len(reply.errors) == 0 {
		return false
	}
	verdict, isError := gm.verdict(data, httpStatusCode)
	return isError && verdict.kind == graphQLVerdictFault
}
