package main

import (
	"embed"
	"io/fs"
)

//go:embed web/index.html web/assets/*
var embeddedWebFS embed.FS

func webAssetsFS() fs.FS {
	sub, err := fs.Sub(embeddedWebFS, "web/assets")
	if err != nil {
		panic("embedded web/assets missing: " + err.Error())
	}
	return sub
}
