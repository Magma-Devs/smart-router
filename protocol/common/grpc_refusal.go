package common

// gRPC codes 7 (PERMISSION_DENIED) and 16 (UNAUTHENTICATED), the provider refusing the router itself
// on gRPC (rulebook Part I R-I, "Same on every interface").
const (
	grpcCodePermissionDenied = 7
	grpcCodeUnauthenticated  = 16
)

// GRPCStatusRefusesRouter reads a gRPC status for the provider refusing the router itself (rulebook
// class C6): code 7 or 16, or a gateway's HTTP 401, 402 or 403 in grpc-go's own "unexpected HTTP
// status code received from server" message, read as the error record reads it (ReadGRPCReply),
// whatever code grpc-go gave it. It returns the status the refusal is counted under: the gRPC code,
// else the gateway's HTTP status. No vendor wording is read (R-0.2).
func GRPCStatusRefusesRouter(code int, message string) (status int, refused bool) {
	if code == grpcCodePermissionDenied || code == grpcCodeUnauthenticated {
		return code, true
	}
	if code == 0 {
		return 0, false
	}
	if _, records := ReadGRPCReply(code, message, nil, false); len(records) > 0 && RESTStatusRefusesRouter(records[0].Status) {
		return records[0].Status, true
	}
	return 0, false
}
