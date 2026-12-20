package main

import "skimmarr/internal/sniff"

const (
	ID_EBML     = sniff.ID_EBML
	ID_SEGMENT  = sniff.ID_SEGMENT
	ID_SEEKHEAD = sniff.ID_SEEKHEAD
	ID_SEEK     = sniff.ID_SEEK
	ID_SEEKID   = sniff.ID_SEEKID
	ID_SEEKPOS  = sniff.ID_SEEKPOS
	ID_CUES     = sniff.ID_CUES
)

func IsMp4FastStart(data []byte) (bool, int64, bool) {
	return sniff.IsMp4FastStart(data)
}

func ReadVint(data []byte, offset int) (int64, int, bool) {
	return sniff.ReadVint(data, offset)
}

func ReadVintID(data []byte, offset int) (uint32, int, bool) {
	return sniff.ReadVintID(data, offset)
}

func GetMkvCuesOffset(data []byte) (bool, int64) {
	return sniff.GetMkvCuesOffset(data)
}
