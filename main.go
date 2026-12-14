// Command hook-quake is a webhook chaos proxy.
package main

import (
	"fmt"
	"os"

	"github.com/leogzz0/hook-quake/internal/cli"
)

func main() {
	if err := cli.NewRoot().Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "hook-quake:", err)
		os.Exit(1)
	}
}
