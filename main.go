package main

import (
	"context"

	_ "github.com/warpstreamlabs/bento/public/components/io"
	_ "github.com/warpstreamlabs/bento/public/components/pure"
	"github.com/warpstreamlabs/bento/public/service"

	_ "github.com/akhenakh/bento-bluesky/bluesky"
)

func main() {
	service.RunCLI(context.Background())
}
