package main

import "encoding/binary"

func buildMp4Box(boxType string, size int64, bodySize int) []byte {
	var header []byte
	if size >= 4294967296 {
		header = make([]byte, 16)
		binary.BigEndian.PutUint32(header[0:4], 1)
		copy(header[4:8], boxType)
		binary.BigEndian.PutUint64(header[8:16], uint64(size))
	} else {
		header = make([]byte, 8)
		binary.BigEndian.PutUint32(header[0:4], uint32(size))
		copy(header[4:8], boxType)
	}
	body := make([]byte, bodySize)
	return append(header, body...)
}

func makeVint(val int64) []byte {
	var size int
	if val < 0x7F {
		size = 1
	} else if val < 0x3FFF {
		size = 2
	} else if val < 0x1FFFFF {
		size = 3
	} else {
		size = 4
	}
	b := make([]byte, size)
	var mask byte = 0x80 >> (size - 1)
	temp := val
	for i := size - 1; i > 0; i-- {
		b[i] = byte(temp & 0xFF)
		temp >>= 8
	}
	b[0] = byte(temp) | mask
	return b
}

func makeVintID(id uint32) []byte {
	if id&0xFF000000 != 0 {
		b := make([]byte, 4)
		binary.BigEndian.PutUint32(b, id)
		return b
	} else if id&0x00FF0000 != 0 {
		b := make([]byte, 3)
		b[0] = byte((id >> 16) & 0xFF)
		b[1] = byte((id >> 8) & 0xFF)
		b[2] = byte(id & 0xFF)
		return b
	} else if id&0x0000FF00 != 0 {
		b := make([]byte, 2)
		b[0] = byte((id >> 8) & 0xFF)
		b[1] = byte(id & 0xFF)
		return b
	}
	return []byte{byte(id & 0xFF)}
}

func makeEbmlElement(id uint32, payload []byte) []byte {
	bID := makeVintID(id)
	bSize := makeVint(int64(len(payload)))
	res := append(bID, bSize...)
	return append(res, payload...)
}
