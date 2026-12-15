package common

// GRPCWriteOutcomeUnknownError is the router's advice after a write may have run.
// Its message is constructed from a fixed sentence and the transaction hash only.
type GRPCWriteOutcomeUnknownError struct{ Message string }

func (e *GRPCWriteOutcomeUnknownError) Error() string { return e.Message }
