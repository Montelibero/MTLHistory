// Package asset describes a Stellar asset (native XLM or issued credit) and
// its Horizon query representation.
package asset

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
)

const (
	TypeNative  = "native"
	TypeAlpha4  = "credit_alphanum4"
	TypeAlpha12 = "credit_alphanum12"
)

var (
	issuerRe = regexp.MustCompile(`^G[A-Z2-7]{55}$`)
	codeRe   = regexp.MustCompile(`^[A-Za-z0-9]{1,12}$`)
)

// Asset is identified by code and issuer, or is native XLM.
type Asset struct {
	Code   string
	Issuer string
	Native bool
}

// Native returns the native XLM asset.
func Native() Asset { return Asset{Native: true} }

// Credit returns an issued asset.
func Credit(code, issuer string) Asset { return Asset{Code: code, Issuer: issuer} }

// UnmarshalJSON accepts {"type":"native"} or {"code":"MTL","issuer":"G..."}
// (an optional "type" must be consistent with the code length).
func (a *Asset) UnmarshalJSON(b []byte) error {
	var raw struct {
		Type   string `json:"type"`
		Code   string `json:"code"`
		Issuer string `json:"issuer"`
	}
	if err := strictUnmarshal(b, &raw); err != nil {
		return err
	}
	switch {
	case raw.Type == TypeNative:
		if raw.Code != "" || raw.Issuer != "" {
			return errors.New("native asset must not have code or issuer")
		}
		*a = Native()
		return nil
	case raw.Type != "" && raw.Type != TypeAlpha4 && raw.Type != TypeAlpha12:
		return fmt.Errorf("unsupported asset type %q", raw.Type)
	}
	*a = Credit(raw.Code, raw.Issuer)
	return a.Validate()
}

// MarshalJSON renders the asset in the configuration form.
func (a Asset) MarshalJSON() ([]byte, error) {
	if a.Native {
		return []byte(`{"type":"native"}`), nil
	}
	type plain struct {
		Code   string `json:"code"`
		Issuer string `json:"issuer"`
	}
	return json.Marshal(plain{Code: a.Code, Issuer: a.Issuer})
}

// Validate checks the asset definition.
func (a Asset) Validate() error {
	if a.Native {
		return nil
	}
	if !codeRe.MatchString(a.Code) {
		return fmt.Errorf("invalid asset code %q", a.Code)
	}
	if !issuerRe.MatchString(a.Issuer) {
		return fmt.Errorf("invalid issuer %q", a.Issuer)
	}
	return nil
}

// Type returns the Horizon asset type.
func (a Asset) Type() string {
	if a.Native {
		return TypeNative
	}
	if len(a.Code) <= 4 {
		return TypeAlpha4
	}
	return TypeAlpha12
}

// IsNative reports whether the asset is XLM.
func (a Asset) IsNative() bool { return a.Native }

// SetParams writes the Horizon query parameters for the asset with the given
// prefix ("base" or "counter") into q.
func (a Asset) SetParams(prefix string, q url.Values) {
	q.Set(prefix+"_asset_type", a.Type())
	if a.Native {
		return
	}
	q.Set(prefix+"_asset_code", a.Code)
	q.Set(prefix+"_asset_issuer", a.Issuer)
}

// String returns "native" or "CODE:ISSUER" (the Horizon asset filter syntax).
func (a Asset) String() string {
	if a.Native {
		return TypeNative
	}
	return a.Code + ":" + a.Issuer
}

// Short returns a compact human-readable name: "XLM" or the asset code.
func (a Asset) Short() string {
	if a.Native {
		return "XLM"
	}
	return a.Code
}

func strictUnmarshal(b []byte, v any) error {
	dec := json.NewDecoder(strings.NewReader(string(b)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	return nil
}
