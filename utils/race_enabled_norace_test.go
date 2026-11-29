//go:build !race

package utils

// raceEnabled reports whether the tests run under the race detector. A sweep over a pure function
// on one goroutine gains nothing from it and runs about ten times slower, so it samples there.
const raceEnabled = false
