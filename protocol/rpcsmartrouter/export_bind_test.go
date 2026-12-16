package rpcsmartrouter

// BindFlagsToViper is RunE's flag bind, for the external tests that wire the real command the way
// RunE does, so they test the bind RunE runs and not a copy of it.
var BindFlagsToViper = bindFlagsToViper
