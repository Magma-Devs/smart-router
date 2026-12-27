package metrics

import "fmt"

// FamilyUnit is what a metric family's value is measured in: a Unit, or the reason the value has
// none. Each package that builds collectors declares one per family beside them; the telemetry
// catalog (cmd/telemetrycatalog) publishes it, and its test fails on a family without one.
type FamilyUnit struct {
	Unit     Unit
	Unitless UnitlessReason
}

// Unit is the unit of a family's value, as the code that writes the value computes it.
type Unit string

const (
	UnitSeconds      Unit = "seconds"
	UnitMilliseconds Unit = "milliseconds"
	UnitBytes        Unit = "bytes"
	// UnitUnixSeconds is a point in time, seconds since the Unix epoch: not a duration.
	UnitUnixSeconds Unit = "unix_seconds"
	// UnitBlockHeight is a block number of the chain the series names.
	UnitBlockHeight Unit = "block_height"
	// UnitBlocks is a number of blocks of the chain the series names: a distance, not a height.
	UnitBlocks Unit = "blocks"
)

// UnitlessReason is why a family's value has no unit.
type UnitlessReason string

const (
	// UnitlessCount: the value counts events (a counter) or things at a moment (a gauge, a
	// histogram's observations).
	UnitlessCount UnitlessReason = "count"
	// UnitlessFlag: the value is 1 or 0, as the family's help defines.
	UnitlessFlag UnitlessReason = "flag"
	// UnitlessCode: the value is a code the family's help decodes.
	UnitlessCode UnitlessReason = "code"
	// UnitlessInfo: the value is always 1, and the labels carry the information.
	UnitlessInfo UnitlessReason = "info"
	// UnitlessScore: the value is a dimensionless score.
	UnitlessScore UnitlessReason = "score"
)

// Units are every Unit a family may declare.
var Units = []Unit{UnitSeconds, UnitMilliseconds, UnitBytes, UnitUnixSeconds, UnitBlockHeight, UnitBlocks}

// UnitlessReasons are every UnitlessReason a family may declare.
var UnitlessReasons = []UnitlessReason{UnitlessCount, UnitlessFlag, UnitlessCode, UnitlessInfo, UnitlessScore}

// Measured is a family whose value is in unit.
func Measured(unit Unit) FamilyUnit { return FamilyUnit{Unit: unit} }

// Unitless is a family whose value has no unit, for reason.
func Unitless(reason UnitlessReason) FamilyUnit { return FamilyUnit{Unitless: reason} }

// Validate refuses a FamilyUnit that sets both or neither of its fields, or a value outside Units
// and UnitlessReasons.
func (f FamilyUnit) Validate() error {
	switch {
	case f.Unit != "" && f.Unitless != "":
		return fmt.Errorf("declares both the unit %q and the unitless reason %q", f.Unit, f.Unitless)
	case f.Unit != "":
		for _, unit := range Units {
			if f.Unit == unit {
				return nil
			}
		}
		return fmt.Errorf("unit %q is none of %v", f.Unit, Units)
	case f.Unitless != "":
		for _, reason := range UnitlessReasons {
			if f.Unitless == reason {
				return nil
			}
		}
		return fmt.Errorf("unitless reason %q is none of %v", f.Unitless, UnitlessReasons)
	}
	return fmt.Errorf("declares neither a unit nor a unitless reason")
}
