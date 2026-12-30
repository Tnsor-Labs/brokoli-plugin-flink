package flink

import (
	"slices"
	"testing"
)

func TestSplit(t *testing.T) {
	for script, want := range map[string][]string{
		"":                               nil,
		" ;; -- nothing\n; /* ; */ ":     nil,
		"SELECT 1":                       {"SELECT 1"},
		"SELECT 1; SELECT 2;":            {"SELECT 1", "SELECT 2"},
		"-- a; b\nSELECT 1 /* ; */ ; x":  {"-- a; b\nSELECT 1 /* ; */", "x"},
		"SELECT 'a;b', 'it''s;', `c;d`;": {"SELECT 'a;b', 'it''s;', `c;d`"},
		"SELECT 'no end; ":               {"SELECT 'no end;"},
		"/* no end; ":                    nil,
		"SELECT 1 -- ; end":              {"SELECT 1 -- ; end"},
		"execute statement set begin insert into a select 1; insert into b select case when x then 1 end; end; select 1": {
			"execute statement set begin insert into a select 1; insert into b select case when x then 1 end; end", "select 1"},
		"EXECUTE STATEMENT SET\nBEGIN INSERT INTO `end` VALUES (1); END": {"EXECUTE STATEMENT SET\nBEGIN INSERT INTO `end` VALUES (1); END"},
		"SELECT CASE WHEN a THEN 1 END; SELECT 'STATEMENT SET BEGIN'; SELECT 3": {
			"SELECT CASE WHEN a THEN 1 END", "SELECT 'STATEMENT SET BEGIN'", "SELECT 3"},
		"SELECT ação; é": {"SELECT ação", "é"},
	} {
		if got := split(script); !slices.Equal(got, want) {
			t.Errorf("%q:\n got %q\nwant %q", script, got, want)
		}
	}
}

func TestCause(t *testing.T) {
	for trace, want := range map[string]string{
		"": "",
		"org.x.A: outer\n\tat org.x.B(B.java:1)\nCaused by: org.x.C: inner: reason\n\tat y\n": "inner: reason",
		"org.x.A: outer\nCaused by: java.lang.NullPointerException\n\tat y":                   "java.lang.NullPointerException",
		"java.lang.ClassNotFoundException: a.B":                                               "java.lang.ClassNotFoundException: a.B",
		"only: words here":                                                                    "words here",
		"<html>bad gateway</html>":                                                            "<html>bad gateway</html>",
	} {
		if got := cause(trace); got != want {
			t.Errorf("%q: %q, want %q", trace, got, want)
		}
	}
}
