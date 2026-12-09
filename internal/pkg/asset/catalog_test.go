package asset

import (
	"strings"
	"testing"
)

func TestNormalize(t *testing.T) {
	const tron = "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
	for _, test := range []struct{ input, want string }{
		{" " + tron + " ", tron},
		{" 0xABCD ", "0xabcd"},
		{strings.ToUpper(NativeAddress), NativeAddress},
	} {
		if got := Normalize(test.input); got != test.want {
			t.Errorf("Normalize(%q) = %q, want %q", test.input, got, test.want)
		}
	}
}
