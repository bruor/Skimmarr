package main

import "skimmarr/internal/rangeset"

type ByteRange = rangeset.ByteRange
type RangeSet = rangeset.RangeSet

func NewRangeSet() *RangeSet {
	return rangeset.NewRangeSet()
}
