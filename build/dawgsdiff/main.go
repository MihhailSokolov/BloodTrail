// SPDX-License-Identifier: Apache-2.0

// Command dawgsdiff is the two ends of build/dawgs-diff.sh, which shows what a new dawgs version
// does differently with Cypher:
//
//	dawgsdiff extract DIR...        every Cypher query found in the directories, one JSON object per line
//	dawgsdiff compare OLD NEW FILES a Markdown report of two files written by the engine's
//	                                TestDumpTranslations, one per dawgs version, with the Markdown
//	                                section in FILES, on dawgs' own changed files, put into it
//
// The report exists because the suites compare the engine with PostgreSQL only where the engine
// chooses to answer. A dawgs release that changes what PostgreSQL returns for a query the engine
// goes on answering its old way can pass them, so somebody has to read the changed translations of
// the queries it answers. This command finds them.
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
)

const usage = `usage: dawgsdiff extract DIR... | dawgsdiff compare OLD NEW FILES`

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "dawgsdiff:", err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	switch {
	case len(args) >= 2 && args[0] == "extract":
		queries, err := extract(args[1:])
		if err != nil {
			return err
		}
		if len(queries) == 0 {
			return fmt.Errorf("no Cypher query under %v", args[1:])
		}
		enc := json.NewEncoder(out)
		enc.SetEscapeHTML(false)
		for _, q := range queries {
			if err := enc.Encode(q); err != nil {
				return err
			}
		}
		return nil
	case len(args) == 4 && args[0] == "compare":
		old, err := readTranslations(args[1])
		if err != nil {
			return err
		}
		new, err := readTranslations(args[2])
		if err != nil {
			return err
		}
		changed, err := os.ReadFile(args[3])
		if err != nil {
			return err
		}
		return compare(out, old, new, string(changed))
	default:
		return fmt.Errorf("%s", usage)
	}
}

// readTranslations reads a file TestDumpTranslations wrote.
func readTranslations(path string) ([]translation, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	var all []translation
	dec := json.NewDecoder(bufio.NewReader(f))
	for {
		var tr translation
		if err := dec.Decode(&tr); err == io.EOF {
			return all, nil
		} else if err != nil {
			return nil, fmt.Errorf("%s, entry %d: %w", path, len(all)+1, err)
		}
		all = append(all, tr)
	}
}
