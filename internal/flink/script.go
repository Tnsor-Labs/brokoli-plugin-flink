package flink

import (
	"strings"
	"unicode"
)

// split divides a script into its statements, without the semicolons. Those
// in a text, a quoted name or a comment do not count, and neither do those
// between BEGIN and END of a statement set. A part that has nothing but
// comments is left out.
func split(script string) []string {
	var (
		statements []string
		start      int
		words      bool     // the statement has more than comments
		last       []string // its latest words, to know a statement set
		inSet      bool
		cases      int // CASE has an END of its own
	)
	end := func(i int) {
		if words {
			statements = append(statements, strings.TrimSpace(script[start:i]))
		}
		start, words, last, inSet, cases = i+1, false, nil, false, 0
	}
	for i := 0; i < len(script); {
		switch c := script[i]; {
		case strings.HasPrefix(script[i:], "--"):
			i = after(script, i, "\n")
		case strings.HasPrefix(script[i:], "/*"):
			i = after(script, i+2, "*/")
		case c == '\'' || c == '`' || c == '"':
			i = after(script, i+1, string(c)) // a doubled quote starts the next text at once
			words, last = true, nil
		case c == ';':
			if inSet {
				i++
				continue
			}
			end(i)
			i++
		case isWord(rune(c)):
			from := i
			for i < len(script) && isWord(rune(script[i])) {
				i++
			}
			word := strings.ToUpper(script[from:i])
			words, last = true, append(last, word)
			if n := len(last); n >= 3 && last[n-3] == "STATEMENT" && last[n-2] == "SET" && word == "BEGIN" {
				inSet = true
			}
			switch {
			case word == "CASE":
				cases++
			case word == "END" && cases > 0:
				cases--
			case word == "END":
				inSet = false
			}
		default:
			if !unicode.IsSpace(rune(c)) {
				words, last = true, nil
			}
			i++
		}
	}
	end(len(script))
	return statements
}

func isWord(r rune) bool { return r == '_' || r >= 0x80 || unicode.IsLetter(r) || unicode.IsDigit(r) }

// after is the place behind the next mark, or the end.
func after(s string, from int, mark string) int {
	if i := strings.Index(s[min(from, len(s)):], mark); i >= 0 {
		return from + i + len(mark)
	}
	return len(s)
}
